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
    bin: String,
    http: String,
    output: PathBuf,
}

impl Pipeline {
    fn start(name: &str, args: &[&str], env: &[(&str, &str)]) -> Self {
        // Hold all listeners at once so the ports are different.
        let ports: Vec<_> = (0..3)
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let [ingest, bin, http] = [0, 1, 2].map(|i| ports[i].local_addr().unwrap().to_string());
        drop(ports);
        let output = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("{name}.jsonl"));
        let _ = std::fs::remove_file(&output);

        let mut cmd = Command::new(env!("CARGO_BIN_EXE_rust_dp"));
        cmd.args(["run", "--parsers", "4", "--shards", "3"])
            .args(["--listen", &ingest, "--listen-bin", &bin])
            .args(["--http", &http, "--output"])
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
            bin,
            http,
            output,
        };
        wait_until("server to start", || {
            p.get("/health").is_some()
                && TcpStream::connect(&p.ingest).is_ok()
                && TcpStream::connect(&p.bin).is_ok()
        });
        p
    }

    fn connect(&self) -> TcpStream {
        let s = TcpStream::connect(&self.ingest).unwrap();
        s.set_nodelay(true).unwrap();
        s
    }

    /// Connect to the binary port and send the header.
    fn connect_bin(&self) -> TcpStream {
        let mut s = TcpStream::connect(&self.bin).unwrap();
        s.set_nodelay(true).unwrap();
        s.write_all(BIN_HEADER).unwrap();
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

    /// Sum of `count` per (key, window_start) in the output file. Id keys
    /// (`key_id`) appear as `#<id>`. Panics if a window was written twice.
    fn written(&self) -> HashMap<(String, u64), u64> {
        let mut m = HashMap::new();
        for line in std::fs::read_to_string(&self.output).unwrap().lines() {
            let v: serde_json::Value = serde_json::from_str(line).unwrap();
            let key = match (v["key"].as_str(), v["key_id"].as_u64()) {
                (Some(name), None) => name.to_owned(),
                (None, Some(id)) => format!("#{id}"),
                _ => panic!("need exactly one of key / key_id: {line}"),
            };
            let id = (key, v["window_start"].as_u64().unwrap());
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

/// Binary port header (spec §12.1): "RDPB", version 1, flags 0.
const BIN_HEADER: &[u8] = b"RDPB\x01\x00\x00\x00";

/// One 24-byte binary record, written independently of the server's code.
fn record(key_id: u64, value: f64, ts: u64) -> Vec<u8> {
    [key_id.to_le_bytes(), value.to_le_bytes(), ts.to_le_bytes()].concat()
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

#[test]
fn binary_every_event_is_written_late_or_bad() {
    const CONNS: u64 = 4;
    const PER_CONN: u64 = 20_000;
    // Same plan as the JSON test above, over the binary port.
    let p = Pipeline::start(
        "bin_accounting",
        &["--idle-flush-ms", "500", "--lateness-ms", "60000"],
        &[],
    );
    let t = base_ts();

    std::thread::scope(|s| {
        for c in 0..CONNS {
            let mut sock = p.connect_bin();
            s.spawn(move || {
                let mut buf = Vec::new();
                for i in 0..PER_CONN {
                    let ts = t + i * 10_000 / PER_CONN;
                    buf.extend(record((i + c) % 100, 1.0, ts));
                    if i % 1000 == 0 {
                        buf.extend(record(1, f64::NAN, ts)); // bad
                    }
                    if buf.len() > 64 * 1024 {
                        sock.write_all(&buf).unwrap();
                        buf.clear();
                    }
                }
                sock.write_all(&buf).unwrap();
            });
        }
    });
    let (good, bad) = (CONNS * PER_CONN, CONNS * PER_CONN / 1000);
    wait_until("all windows to be written", || {
        p.written().values().sum::<u64>() + p.metric("events_late_total") >= good
    });

    let mut sock = p.connect_bin();
    let late: Vec<u8> = (0..100).flat_map(|i| record(i, 1.0, t)).collect();
    sock.write_all(&late).unwrap();
    wait_until("late events", || p.metric("events_late_total") >= 100);

    let written: u64 = p.written().values().sum();
    assert!(p.written().keys().all(|(k, _)| k.starts_with('#')));
    assert_eq!(p.metric("events_bin_total"), good + 100);
    assert_eq!(p.metric("events_bad_total"), bad);
    assert_eq!(p.metric("events_late_total"), 100);
    assert_eq!(p.metric("events_aggregated_total"), written);
    assert_eq!(
        good + bad + 100,
        written + p.metric("events_late_total") + p.metric("events_bad_total")
    );
}

#[test]
fn binary_rejects_bad_header() {
    let p = Pipeline::start("bin_bad_header", &["--idle-flush-ms", "200"], &[]);
    let t = base_ts();
    let bad_headers: [&[u8]; 3] = [
        b"RDPB\x02\x00\x00\x00", // version 2
        b"RDPB\x01\x00\x01\x00", // flags set
        b"{\"key\":\"",          // JSON sent to the binary port
    ];
    for (n, h) in bad_headers.into_iter().enumerate() {
        let mut s = TcpStream::connect(&p.bin).unwrap();
        s.write_all(h).unwrap();
        let _ = s.write_all(&record(1, 1.0, t)); // the server may already be gone
        wait_until("rejection", || {
            p.metric("bin_rejected_total") == n as u64 + 1
        });
    }
    // Connecting and leaving without a byte is a probe, not a bad sender
    // (the startup check in `Pipeline::start` already did this once).
    drop(TcpStream::connect(&p.bin).unwrap());
    // A header cut short by EOF is rejected.
    TcpStream::connect(&p.bin)
        .unwrap()
        .write_all(b"RDP")
        .unwrap();
    wait_until("short header", || p.metric("bin_rejected_total") == 4);

    // A correct sender still works afterwards.
    p.connect_bin().write_all(&record(2, 1.0, t)).unwrap();
    wait_until("good window", || {
        p.written().contains_key(&("#2".into(), t))
    });
    assert_eq!(
        p.metric("events_ok_total"),
        1,
        "nothing from rejected senders"
    );
    assert_eq!(p.written().len(), 1);
}

#[test]
fn binary_partial_record_counts_as_bad() {
    let p = Pipeline::start("bin_partial", &["--idle-flush-ms", "200"], &[]);
    let t = base_ts();
    let mut data: Vec<u8> = (0..3).flat_map(|i| record(i, 1.0, t)).collect();
    data.extend([0xAB; 10]); // cut off mid-record
    let mut sock = p.connect_bin();
    sock.write_all(&data).unwrap();
    drop(sock); // EOF
    wait_until("partial record", || p.metric("events_bad_total") == 1);
    wait_until("windows", || p.written().values().sum::<u64>() == 3);
    assert_eq!(p.metric("events_ok_total"), 3);
}

#[test]
fn json_and_binary_together() {
    let p = Pipeline::start("mixed", &["--idle-flush-ms", "300"], &[]);
    let t = base_ts();
    std::thread::scope(|s| {
        s.spawn(|| {
            let mut sock = p.connect();
            let data: String = (0..1000).map(|_| event("7", t)).collect();
            sock.write_all(data.as_bytes()).unwrap();
        });
        s.spawn(|| {
            let mut sock = p.connect_bin();
            let data: Vec<u8> = (0..1000).flat_map(|_| record(7, 1.0, t)).collect();
            sock.write_all(&data).unwrap();
        });
    });
    wait_until("both windows", || p.written().values().sum::<u64>() == 2000);
    // Name "7" and id 7 are different keys (BIN-8).
    let w = p.written();
    assert_eq!(w[&("7".into(), t)], 1000);
    assert_eq!(w[&("#7".into(), t)], 1000);
    assert_eq!(p.metric("events_bin_total"), 1000);
    assert_eq!(p.metric("events_ok_total"), 2000);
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
