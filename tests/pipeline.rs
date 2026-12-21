//! End-to-end tests: run the real binary, send data over TCP, and compare
//! what was sent with what was actually written to the output file.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const TIMEOUT: Duration = Duration::from_secs(30);

struct Pipeline {
    child: Child,
    ingest: String,
    http: String,
    output: PathBuf,
}

impl Pipeline {
    fn start(name: &str, args: &[&str], env: &[(&str, &str)]) -> Self {
        // Hold both listeners at once so the two ports are different.
        let (a, b) = (
            TcpListener::bind("127.0.0.1:0").unwrap(),
            TcpListener::bind("127.0.0.1:0").unwrap(),
        );
        let ingest = a.local_addr().unwrap().to_string();
        let http = b.local_addr().unwrap().to_string();
        drop((a, b));
        let output = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("{name}.jsonl"));
        let _ = std::fs::remove_file(&output);

        let mut cmd = Command::new(env!("CARGO_BIN_EXE_rust_dp"));
        cmd.args(["run", "--parsers", "4", "--shards", "3"])
            .args(["--listen", &ingest, "--http", &http, "--output"])
            .arg(&output)
            .args(args)
            .envs(env.iter().copied())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        #[cfg(windows)]
        {
            // Own hidden console, so Ctrl+C can target this process alone.
            use std::os::windows::process::CommandExt;
            cmd.creation_flags(0x0800_0000); // CREATE_NO_WINDOW
            // Some shells start us with "ignore Ctrl+C" set, and children
            // inherit it. SAFETY: null handler + 0 just clears that flag.
            unsafe { SetConsoleCtrlHandler(std::ptr::null(), 0) };
        }
        let p = Self {
            child: cmd.spawn().unwrap(),
            ingest,
            http,
            output,
        };
        wait_until("server to start", || {
            p.get("/health").is_some() && TcpStream::connect(&p.ingest).is_ok()
        });
        p
    }

    fn connect(&self) -> TcpStream {
        let s = TcpStream::connect(&self.ingest).unwrap();
        s.set_nodelay(true).unwrap();
        s
    }

    fn get(&self, path: &str) -> Option<String> {
        let mut s = TcpStream::connect(&self.http).ok()?;
        write!(
            s,
            "GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
        )
        .ok()?;
        let mut body = String::new();
        s.read_to_string(&mut body).ok()?;
        Some(body)
    }

    fn metric(&self, name: &str) -> u64 {
        let body = self.get("/metrics").unwrap();
        let prefix = format!("rust_dp_{name} ");
        body.lines()
            .find_map(|l| l.strip_prefix(&prefix))
            .unwrap_or_else(|| panic!("metric {name} missing"))
            .trim()
            .parse()
            .unwrap()
    }

    /// Sum of `count` per (key, window_start) in the output file. Panics if
    /// a window was written twice.
    fn written(&self) -> HashMap<(String, u64), u64> {
        let mut m = HashMap::new();
        for line in std::fs::read_to_string(&self.output).unwrap().lines() {
            let v: serde_json::Value = serde_json::from_str(line).unwrap();
            let id = (
                v["key"].as_str().unwrap().to_owned(),
                v["window_start"].as_u64().unwrap(),
            );
            let dup = m.insert(id.clone(), v["count"].as_u64().unwrap());
            assert!(dup.is_none(), "window written twice: {id:?}");
        }
        m
    }

    fn wait_exit(&mut self) -> ExitStatus {
        let start = Instant::now();
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(start.elapsed() < TIMEOUT, "server did not exit");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Pipeline {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_file(&self.output);
    }
}

fn wait_until(what: &str, mut cond: impl FnMut() -> bool) {
    let start = Instant::now();
    while !cond() {
        assert!(start.elapsed() < TIMEOUT, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Start of a whole-second window 20 s in the past.
fn base_ts() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    (now.as_secs() - 20) * 1000
}

fn event(key: &str, ts: u64) -> String {
    format!("{{\"key\":\"{key}\",\"value\":1,\"ts\":{ts}}}\n")
}

#[test]
fn every_event_is_written_late_or_bad() {
    const CONNS: u64 = 4;
    const PER_CONN: u64 = 20_000;
    // The 4 senders move through event time at their own pace, so one can
    // fall seconds behind another. That is real out-of-order data and would
    // correctly be late with the default 2 s lateness. This test is about
    // accounting, so allow more lateness than the whole 10 s sweep; the idle
    // flush then closes the windows.
    let p = Pipeline::start(
        "accounting",
        &["--idle-flush-ms", "500", "--lateness-ms", "60000"],
        &[],
    );
    let t = base_ts();

    std::thread::scope(|s| {
        for c in 0..CONNS {
            let mut sock = p.connect();
            s.spawn(move || {
                for i in 0..PER_CONN {
                    // Event time sweeps 10 windows; 100 keys shared by all.
                    let ts = t + i * 10_000 / PER_CONN;
                    let mut line = event(&format!("k{}", (i + c) % 100), ts);
                    if i % 1000 == 0 {
                        line.push_str("not json\n");
                    }
                    sock.write_all(line.as_bytes()).unwrap();
                }
            });
        }
    });
    let (good, bad) = (CONNS * PER_CONN, CONNS * PER_CONN / 1000);
    wait_until("all windows to be written", || {
        p.written().values().sum::<u64>() + p.metric("events_late_total") >= good
    });

    // Every window is closed now, so these are genuinely late.
    let mut sock = p.connect();
    for i in 0..100 {
        sock.write_all(event(&format!("k{i}"), t).as_bytes())
            .unwrap();
    }
    wait_until("late events", || p.metric("events_late_total") >= 100);

    let written: u64 = p.written().values().sum();
    assert_eq!(p.metric("events_bad_total"), bad);
    assert_eq!(p.metric("events_late_total"), 100);
    assert_eq!(p.metric("events_aggregated_total"), written);
    assert_eq!(
        good + bad + 100,
        written + p.metric("events_late_total") + p.metric("events_bad_total")
    );
}

/// One parser stalls on a chunk while the others run ahead. The stalled
/// events arrived in order, so they must not be dropped as late.
/// (The stall hook only exists in debug builds.)
#[cfg(debug_assertions)]
#[test]
fn stalled_parser_does_not_make_events_late() {
    let p = Pipeline::start(
        "stalled",
        &["--lateness-ms", "500"],
        &[("RUST_DP_TEST_STALL_MS", "1500")],
    );
    let t = base_ts();
    let mut sock = p.connect();
    let mut send = |data: String, chunks: u64| {
        sock.write_all(data.as_bytes()).unwrap();
        wait_until("chunk pickup", || p.metric("chunks_in_total") >= chunks);
    };
    send(event("a", t), 1);
    send(event("stall-parser", t) + &event("a", t), 2);
    send(event("a", t + 10_000), 3); // another parser moves event time on

    wait_until("window for `a`", || {
        p.written().contains_key(&("a".into(), t))
    });
    wait_until("stalled chunk", || p.metric("events_ok_total") == 4);
    assert_eq!(p.metric("events_late_total"), 0);
    assert_eq!(p.written()[&("a".into(), t)], 2);
}

/// Same stall, but the stream goes quiet: the idle flush must wait for work
/// that is still in progress.
#[cfg(debug_assertions)]
#[test]
fn idle_flush_waits_for_stalled_parser() {
    let p = Pipeline::start(
        "idle_stalled",
        &["--idle-flush-ms", "300"],
        &[("RUST_DP_TEST_STALL_MS", "1500")],
    );
    let t = base_ts();
    let mut sock = p.connect();
    sock.write_all(event("a", t).as_bytes()).unwrap();
    wait_until("first chunk", || p.metric("chunks_in_total") >= 1);
    sock.write_all((event("stall-parser", t) + &event("a", t)).as_bytes())
        .unwrap();

    wait_until("window for `a`", || {
        p.written().contains_key(&("a".into(), t))
    });
    wait_until("stalled chunk", || p.metric("events_ok_total") == 3);
    assert_eq!(p.metric("events_late_total"), 0);
    assert_eq!(p.written()[&("a".into(), t)], 2);
}

#[test]
fn ctrl_c_writes_open_windows_before_exit() {
    let mut p = Pipeline::start("ctrl_c", &["--idle-flush-ms", "600000"], &[]);
    let t = base_ts();
    let mut sock = p.connect();
    for i in 0..1000 {
        sock.write_all(event(&format!("k{i}"), t).as_bytes())
            .unwrap();
    }
    wait_until("events to be parsed", || {
        p.metric("events_ok_total") == 1000
    });
    assert!(p.written().is_empty(), "window should still be open");

    send_ctrl_c(p.child.id());
    assert!(p.wait_exit().success());
    assert_eq!(p.written().values().sum::<u64>(), 1000);
}

#[cfg(windows)]
#[link(name = "kernel32")]
unsafe extern "system" {
    fn SetConsoleCtrlHandler(handler: *const u8, add: i32) -> i32;
}

#[cfg(unix)]
fn send_ctrl_c(pid: u32) {
    let ok = Command::new("kill").args(["-INT", &pid.to_string()]);
    assert!({ ok }.status().unwrap().success());
}

/// Windows delivers Ctrl+C per console, and attaching to another console
/// would break this test's own output, so a short-lived copy of the test
/// binary does it.
#[cfg(windows)]
fn send_ctrl_c(pid: u32) {
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "ctrl_c_helper"])
        .env("CTRL_C_PID", pid.to_string())
        .stdout(Stdio::null())
        .status()
        .unwrap();
    assert!(status.success(), "could not send Ctrl+C");
}

#[cfg(windows)]
#[test]
#[ignore = "helper process for ctrl_c_writes_open_windows_before_exit"]
fn ctrl_c_helper() {
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn FreeConsole() -> i32;
        fn AttachConsole(pid: u32) -> i32;
        fn GenerateConsoleCtrlEvent(event: u32, group: u32) -> i32;
    }
    let Ok(pid) = std::env::var("CTRL_C_PID") else {
        return; // run directly via `--ignored`; nothing to do
    };
    // SAFETY: plain Win32 calls with no pointers other than the documented
    // null handler, which makes this process ignore the Ctrl+C it sends.
    unsafe {
        FreeConsole();
        assert_ne!(AttachConsole(pid.parse().unwrap()), 0);
        assert_ne!(SetConsoleCtrlHandler(std::ptr::null(), 1), 0);
        assert_ne!(GenerateConsoleCtrlEvent(0, 0), 0);
    }
    std::thread::sleep(Duration::from_millis(200));
}
