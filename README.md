# rust_dp: real-time streaming data pipeline in Rust

Ingests newline-delimited JSON events over TCP, aggregates them into
event-time tumbling windows per key (count/sum/min/max/mean), and writes
results as they close. Exposes `/health` and Prometheus `/metrics`.

**Measured on this machine (20 logical CPUs, generator on the same box):
~20 M events/s, ~1.1 GB/s of JSON, 0 events lost.**

---

## 1. Toolchain setup (Windows)

Rust on Windows uses the MSVC linker, which comes from Visual Studio's
**"Desktop development with C++"** workload (already installed here: VS Build Tools 2026).

```powershell
winget install --id Rustlang.Rustup -e        # installs rustup, cargo, rustc
# open a NEW terminal so %USERPROFILE%\.cargo\bin is on PATH
rustup default stable
rustup component add clippy rustfmt rust-analyzer
rustc --version; cargo --version
```

Keep it current with `rustup update`.

**Editor:** VS Code + the *rust-analyzer* extension (+ *CodeLLDB* for debugging),
or JetBrains RustRover. Visual Studio itself has weak Rust support.

Optional tools you'll want later:

```powershell
cargo install cargo-watch      # cargo watch -x test   (re-run on save)
cargo install cargo-nextest    # faster test runner
cargo install cargo-audit      # security advisories in dependencies
cargo install samply           # sampling profiler -> Firefox profiler UI
cargo install flamegraph       # flamegraphs (uses ETW/dtrace on Windows)
```

## 2. Build, test, run

```powershell
cargo test                                   # unit tests
cargo clippy --all-targets -- -D warnings    # lints
cargo build --release                        # optimised binary: target\release\rust_dp.exe

# terminal 1: the pipeline
.\target\release\rust_dp.exe run --output results.jsonl

# terminal 2: synthetic load (0 = unlimited rate)
.\target\release\rust_dp.exe gen --conns 4 --rate 0 --duration-secs 10

# terminal 3
curl http://127.0.0.1:9090/metrics
```

Press **Ctrl+C** in terminal 1 for a graceful drain: in-flight data is
processed and every open window is flushed before exit.

Send your own data (one JSON object per line, `ts` = epoch ms):

```json
{"key":"sensor-42","value":12.5,"ts":1734160000000}
```

`RUST_LOG=debug` gives more logs. `rust_dp run --help` lists every option.

## 3. Architecture

```text
 TCP clients ──► [ingest: tokio, 2 I/O threads]   async, adaptive batching
                       │ Bytes chunks (zero-copy)         bounded MPMC channel
                       ▼
                 [parse × P: OS threads]          SIMD line split, zero-copy JSON,
                       │ Vec<Event> per shard          hash(key) → shard
                       ▼
                 [shard × S: OS threads]          owns its keys; no locks
                       │ Vec<WindowResult>             event-time windows + watermark
                       ▼
                 [sink: thread] ──► results.jsonl  batched, buffered writes
```

| File | Role |
|---|---|
| `src/ingest.rs` | Tokio TCP server; reads into 256 KB buffers, ships up to the last `\n` |
| `src/parse.rs` | Parser threads: `memchr` line split, `serde_json` with borrowed keys, routing |
| `src/aggregate.rs` | Shard threads: `BTreeMap<window, HashMap<key, Stats>>`, watermark, late drops |
| `src/sink.rs` | `Sink` trait + JSONL implementation |
| `src/metrics.rs` | Atomic counters, Prometheus text, throughput logger |
| `src/generator.rs` | Load generator |
| `src/main.rs` | CLI, wiring, graceful shutdown |

### Why it's fast: the design rules

1. **Separate I/O from CPU work.** Tokio handles sockets on a few threads; parsing
   and aggregation run on dedicated OS threads. CPU-heavy code on the async
   runtime starves the network.
2. **Batch every hop.** One channel send moves a whole chunk (thousands of
   events), not one event. Batch size adapts to load automatically, so you get
   low latency when traffic is quiet and high throughput when it's busy.
3. **Zero-copy.** `Bytes` is ref-counted; JSON keys are borrowed from the
   network buffer (`Cow<str>`). Allocate once, when the event is kept.
4. **Shared-nothing state.** Each key belongs to one shard thread, so there are
   no mutexes on the hot path. To scale, add shards.
5. **Bounded channels everywhere = backpressure.** A slow sink slows the
   shards, then the parsers, then the socket reads, then TCP throttles the
   clients. Memory stays flat instead of growing until the process crashes.
6. **Release profile:** `lto = "fat"`, `codegen-units = 1`, `panic = "abort"`,
   `target-cpu=native` (`.cargo/config.toml`; remove it to ship binaries to
   other machines), plus the `mimalloc` allocator.

### Time semantics

* Windows are `[start, start + window_ms)` in **event time** (`ts`), not arrival time.
* Watermark = max event time seen − `--lateness-ms`. A window is emitted once its end ≤ watermark.
* Events for a window that was already emitted are counted as `late` and dropped.
* Events more than 60 s in the future are rejected, so one bad clock can't close every window early.
* If a shard gets no data for `--idle-flush-ms`, it flushes, so results never get stuck.

## 4. Tuning

| Knob | Default | Notes |
|---|---|---|
| `--parsers` | CPUs/2 | Main throughput lever (JSON parsing is the hot spot) |
| `--shards` | CPUs/4 | Raise for many keys / heavy per-key state |
| `--io-threads` | 2 | Raise only for thousands of connections or TLS |
| `--channel-cap` | 256 | Bigger absorbs bursts but uses more memory and adds latency |
| `--window-ms` / `--lateness-ms` | 1000 / 2000 | End-to-end latency ≈ window + lateness |

How to profile: `cargo build --release`, then `samply record .\target\release\rust_dp.exe run`.
Always measure before optimising.

## 5. Path to production scale

This binary scales **vertically** (more cores means more parsers and shards).
To scale **horizontally** and survive failures:

1. **Durable input.** Put Kafka / Redpanda in front (`rdkafka` crate). Partition
   by key so each pipeline instance owns a set of partitions, like a shard but
   across machines. Consumer groups rebalance automatically.
2. **Fault-tolerant state.** Periodically snapshot shard state (to RocksDB via
   `rocksdb`, or to object storage) together with the Kafka offsets, then
   restore on restart. Commit offsets only after the sink acknowledges, for
   at-least-once delivery. Use idempotent or transactional sinks for
   effectively-once.
3. **Real sinks.** Implement `Sink` for ClickHouse (`clickhouse` crate), Postgres
   `COPY` (`tokio-postgres`), Kafka, or Parquet on S3 (`arrow` + `parquet` +
   `object_store`). Bulk-write each batch.
4. **Faster decoding.** Use `simd-json` or `sonic-rs` for JSON, or switch to a binary
   format (Protobuf via `prost`, Avro, Cap'n Proto) for a 3–10× parsing win.
   For columnar analytics, use Apache Arrow `RecordBatch` + DataFusion/Polars.
5. **Observability.** `tracing` + OpenTelemetry (`tracing-opentelemetry`), scrape
   `/metrics` with Prometheus, and alert on `events_late`, `events_bad`, and
   rising channel depth.
6. **Deploy.** Small static container (`FROM gcr.io/distroless/cc` or `scratch` with
   the musl target), Kubernetes with `/health` probes, HPA on CPU or consumer lag,
   and a SIGTERM drain (already implemented for Ctrl+C).

## 6. Learning path

1. *The Rust Programming Language* (doc.rust-lang.org/book): ownership, borrowing, traits, errors.
2. *Rust by Example* + Rustlings exercises.
3. Tokio tutorial (tokio.rs/tokio/tutorial): async, tasks, channels, `select!`.
4. *Rust Atomics and Locks* (Mara Bos): the concurrency model behind this code.
5. *The Rust Performance Book* (nnethercote.github.io/perf-book).
6. *Zero To Production In Rust* (Luca Palmieri): production web services.
