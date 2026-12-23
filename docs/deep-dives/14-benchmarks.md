# Benchmarks

> **What you will learn:** how fast Redix runs, how the numbers were measured, and the test suites that run on every change, including side-by-side comparisons with Redis.

## Results

Benchmarks conducted on **23 December 2026** under sustained background load on an Intel Core i9-9880H workstation (8 physical cores / 16 threads, 16 GB RAM, macOS 15.7.5, `rustc 1.97.1`), using a validated C pipeline client against Redis 7.4.7 and Redix 1.0.1. Builds used the release profile (`lto = "fat"`, `codegen-units = 1`); Redix ran with `--shards 16`, legacy clock, memory-only storage, and no journal/AOF/RDB. Each workload used 64-byte values, 1,024 preloaded keys, and 5 alternating paired trials of 3,000,000 timed operations per configuration and workload; host load at start was `3.54 4.69 5.45`. Figures are medians; every reply was validated and all runs reported zero errors.

| Operation | Clients | Pipeline | Redis 7.4.7 requests/s | Redix 1.0.1 requests/s | Redix ratio |
|---|---:|---:|---:|---:|---:|
| GET | 1 | 256 | 1,133,178 | 6,222,943 | 5.49× |
| SET | 1 | 256 | 721,159 | 6,152,218 | 8.53× |
| 80/20 mixed | 1 | 256 | 930,099 | 5,606,292 | 6.03× |
| GET | 16 | 16 | 708,935 | 2,648,934 | 3.74× |
| SET | 16 | 16 | 573,638 | 2,655,015 | 4.63× |
| 80/20 mixed | 16 | 16 | 661,946 | 2,610,037 | 3.94× |

### Server CPU per operation

| Operation | Clients | Pipeline | Redis user µs/op | Redis sys µs/op | Redix user µs/op | Redix sys µs/op |
|---|---:|---:|---:|---:|---:|---:|
| GET | 1 | 256 | 0.732 | 0.054 | 0.041 | 0.036 |
| SET | 1 | 256 | 1.202 | 0.077 | 0.050 | 0.035 |
| 80/20 mixed | 1 | 256 | 0.892 | 0.059 | 0.050 | 0.036 |
| GET | 16 | 16 | 0.955 | 0.425 | 0.150 | 0.576 |
| SET | 16 | 16 | 1.332 | 0.410 | 0.185 | 0.569 |
| 80/20 mixed | 16 | 16 | 1.054 | 0.425 | 0.164 | 0.587 |

Redix performs **6.4–24.0× less server user-space work per operation** across the `16c-P16` and `1c-P256` configurations. On this host, a no-op loopback responder measured roughly 2.45–2.55M req/s under the 16c-P16 protocol and roughly 4.9–6.8M req/s under the 1c-P256 protocol. The 16c-P16 Redix results are at the local loopback ceiling, and the 1c-P256 results approach their separate single-connection ceiling. On a faster client/host the lower server CPU per operation leaves headroom for larger wall-clock ratios.

### 20 December 2026 run

Benchmarks conducted on **20 December 2026** under sustained background load on an Intel Core i9-9880H workstation (8 physical cores / 16 threads, 16 GB RAM, macOS 15.7.5, `rustc 1.97.1`), using a validated C pipeline client against Redis 7.4.7 and Redix 1.0.1. Builds used the release profile (`lto = "fat"`, `codegen-units = 1`); Redix ran with `--shards 16`, legacy clock, memory-only storage, and no journal/AOF/RDB. Each workload used 64-byte values, 1,024 preloaded keys, and 5 alternating paired trials of 3,000,000 timed operations per configuration and workload; host load at start was `5.86 6.41 5.69`. Figures are medians; every reply was validated and all runs reported zero errors.

| Operation | Clients | Pipeline | Redis 7.4.7 requests/s | Redix 1.0.1 requests/s | Redix ratio |
|---|---:|---:|---:|---:|---:|
| GET | 1 | 256 | 1,201,932 | 6,176,614 | 5.14× |
| SET | 1 | 256 | 840,045 | 6,489,405 | 7.73× |
| 80/20 mixed | 1 | 256 | 871,841 | 4,694,740 | 5.38× |
| GET | 16 | 16 | 687,126 | 2,478,180 | 3.61× |
| SET | 16 | 16 | 565,433 | 2,639,778 | 4.67× |
| 80/20 mixed | 16 | 16 | 640,039 | 2,448,692 | 3.83× |

#### Server CPU per operation

| Operation | Clients | Pipeline | Redis user µs/op | Redis sys µs/op | Redix user µs/op | Redix sys µs/op |
|---|---:|---:|---:|---:|---:|---:|
| GET | 1 | 256 | 0.700 | 0.050 | 0.047 | 0.037 |
| SET | 1 | 256 | 1.053 | 0.060 | 0.050 | 0.033 |
| 80/20 mixed | 1 | 256 | 0.947 | 0.063 | 0.063 | 0.043 |
| GET | 16 | 16 | 0.990 | 0.447 | 0.193 | 0.727 |
| SET | 16 | 16 | 1.347 | 0.420 | 0.207 | 0.627 |
| 80/20 mixed | 16 | 16 | 1.100 | 0.463 | 0.210 | 0.727 |

Redix performs **5.1–21.1× less server user-space work per operation** across the `16c-P16` and `1c-P256` configurations. On this host, a no-op loopback responder measured roughly 2.45–2.55M req/s under the 16c-P16 protocol and roughly 4.9–6.8M req/s under the 1c-P256 protocol. The 16c-P16 Redix results are at the local loopback ceiling, and the 1c-P256 results approach their separate single-connection ceiling. On a faster client/host the lower server CPU per operation leaves headroom for larger wall-clock ratios.

### Large-value reads

Values at or above 16 KiB now use a zero-copy response path: the immutable `Arc<Entry>` is retained while the command lock is released, and a vectored write (`write_vectored` / `writev`) drains the header, stored payload, and trailer directly from existing memory without copying the payload through a reply buffer. Snapshot isolation is preserved because mutations replace the entry through `Arc::make_mut`.

Measured with a validated 1 MiB GET client (400 timed requests per trial, three alternating trials):

| Clients | Pipeline | Redis GB/s | Redix GB/s | Redix ratio |
|---:|---:|---:|---:|---:|
| 1 | 1 | 3.08 | 5.04 | 1.64× |
| 4 | 1 | 2.87 | 5.84 | 2.04× |
| 4 | 4 | 2.24 | 3.86 | 1.72× |
| 16 | 1 | 2.32 | 3.38 | 1.46× |

### I/O

This suite measures bytes and system calls instead of small-request throughput. It ran on **23 December 2026** on the same workstation, against Redis 7.4.7. Each server and case has 5 paired trials of 0.5 seconds with alternating order, one request in flight per connection, and zero validation failures. Figures are medians.

**Payload throughput**, memory only, 4 clients:

| Operation | Value size | Redis GB/s | Redix GB/s | Redix ratio | Redis syscalls/op | Redix syscalls/op | Redis CPU µs/op | Redix CPU µs/op |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| GET | 1 KiB | 0.10 | 0.13 | 1.34× | 2.5 | 2.0 | 10.3 | 10.8 |
| GET | 16 KiB | 1.11 | 1.87 | 1.69× | 2.5 | 2.0 | 14.7 | 13.2 |
| GET | 64 KiB | 2.70 | 4.85 | 1.79× | 3.5 | 2.0 | 24.1 | 19.3 |
| GET | 1 MiB | 4.29 | 7.54 | 1.76× | 3.4 | 2.0 | 244.7 | 261.6 |
| SET | 1 KiB | 0.09 | 0.14 | 1.52× | 2.5 | 2.0 | 11.0 | 10.2 |
| SET | 16 KiB | 1.27 | 1.97 | 1.55× | 2.5 | 2.0 | 12.7 | 11.5 |
| SET | 64 KiB | 3.26 | 4.72 | 1.45× | 3.5 | 3.5 | 20.0 | 22.7 |
| SET | 1 MiB | 4.77 | 6.32 | 1.33× | 3.6 | 23.0 | 219.2 | 375.7 |

A GET costs Redix about two system calls at every size: one read and one vectored write. A large SET arrives in pieces, because each connection has its own thread that reads data as soon as it lands. That finishes sooner than Redis at 1 MiB, but uses more CPU.

**Durable writes**, 64-byte SET, synced to disk before each reply. Redis runs with `appendfsync always`:

| Clients | Redis AOF writes/s | Redix AOF writes/s | Redix journal writes/s |
|---:|---:|---:|---:|
| 1 | 52 | 51 | 50 |
| 16 | 415 | 395 | 401 |
| 64 | 1,723 | 1,604 | 1,592 |

The disk sync dominates here, so all three land within about 8% of each other. Both servers share one sync between concurrent writes, which is why throughput grows with the number of clients.

```sh
cc -O3 -pthread -o io_client tools/io_client.c
python3 tools/io_benchmark.py --redis /usr/local/bin/redis-server \
  --redix target/release/rr-node --client ./io_client --out io.json
```

### Saved benchmark data

- [Benchmark data directory](../benchmarks/README.md) — method, protocol, and file guide.
- [2026-12-20.json](../benchmarks/2026-12-20.json) — date/time in UTC and local offset, hostname, CPU/OS/Rust versions, git commit, binary and client SHA-256 hashes, exact protocol, raw trial rows, medians, CPU counters, and large-read results.
- [2026-12-20.csv](../benchmarks/2026-12-20.csv) — raw 64-byte trial rows with date columns, server user/sys CPU, instructions and cycles per operation.
- [2026-12-20-large-read.csv](../benchmarks/2026-12-20-large-read.csv) — raw 1 MiB read trials.
- [benchmark_client.c](../../tools/benchmark_client.c) and [bulk_read_client.c](../../tools/bulk_read_client.c) — validated C clients used for the saved run.
- [2026-12-20-fastpath.json](../benchmarks/2026-12-20-fastpath.json), [CSV](../benchmarks/2026-12-20-fastpath.csv), [TXT](../benchmarks/2026-12-20-fastpath.txt) — frozen fast-path canary-vs-current paired run.
- [2026-12-20-redis-vs-redix.json](../benchmarks/2026-12-20-redis-vs-redix.json), [CSV](../benchmarks/2026-12-20-redis-vs-redix.csv), [TXT](../benchmarks/2026-12-20-redis-vs-redix.txt) — frozen fast-path Redis-vs-Redix paired run.
- [2026-12-23-redis-vs-redix.json](../benchmarks/2026-12-23-redis-vs-redix.json), [CSV](../benchmarks/2026-12-23-redis-vs-redix.csv) — Redis-vs-Redix paired run with every raw trial.
- [2026-12-23-io.json](../benchmarks/2026-12-23-io.json) — I/O run: every raw trial, medians, system calls and CPU per operation.
- [io_benchmark.py](../../tools/io_benchmark.py) and [io_client.c](../../tools/io_client.c) — the I/O suite and its validated client.

The original saved run contains **18 timed 64-byte trials** (3 workloads × 2 servers × 3 trials × 2,000,000 operations = **36,000,000 timed operations**) plus **24 large-read trials**, with zero response validation failures. The new paired fast-path captures cover both configurations (2 configurations × 3 workloads × 2 servers × 5 trials × 3,000,000 operations = **180,000,000 timed operations**) as summary output without raw per-trial rows. `sh tools/verify.sh` passes (boundaries, formatting, clippy `-D warnings`, workspace tests, debug build, live checks); `tools/live.py` matches all 114 differential Redis responses; `tools/recovery.py` passes RDB/AOF/replication checks.

The featured interactive benchmark visualization is at [assets/repo/concurrency.svg](../assets/repo/concurrency.svg).

## How Redix is tested

### The pipeline

```mermaid
flowchart LR
    A[Crate boundary check] --> B[cargo fmt]
    B --> C[cargo clippy -D warnings]
    C --> D[cargo test]
    D --> E[Debug build]
    E --> F[Live protocol and concurrency checks]
```

```sh
sh tools/verify.sh
```

| Step | Command | Fails when |
|---|---|---|
| 1 | `python3 tools/boundaries.py --self-test` | A crate gains a dependency outside the reviewed policy, or the check itself stops catching a planted violation. |
| 2 | `cargo fmt --all -- --check` | Formatting drifts. |
| 3 | `cargo clippy --workspace --locked --offline --all-targets --all-features -- -D warnings` | Any lint fires. |
| 4 | `cargo test --workspace --offline --locked --all-features` | Any unit or integration test fails. |
| 5 | `cargo build --offline --locked -p rr-node` | The server does not build. |
| 6 | `python3 tools/live.py` | A live protocol or concurrency check fails. |

CI runs the same script on every push to `main` and every pull request.

#### Live checks

`tools/live.py` starts real server processes on ephemeral ports and checks:

- Pipelining, RESP3, and the Lua sandbox.
- `WATCH` conflicts and concurrent atomic multi-key transactions.
- 240 queued `EXEC` transactions and 240 coherent multi-key reads under concurrency.
- 480 concurrent increments on one counter, with no lost update.
- Journal restart, restart with a different shard count, expiry across restarts, and refusal of a corrupt journal.

### Side-by-side with Redis 7.4.7

```sh
RR_REFERENCE=/usr/local/bin/redis-server \
RR_BIN=target/release/rr-node \
python3 tools/live.py
```

```mermaid
flowchart LR
    T[Command sequence] --> R[(Redis 7.4.7)]
    T --> X[(Redix)]
    R --> CMP{Compare each reply}
    X --> CMP
    CMP -->|all equal| PASS
    CMP -->|any differs| FAIL
```

The same sequence goes to both servers and 114 replies are compared one by one, across connection, string, list, set, hash, sorted set, bitmap, transaction, Stream, TTL, and scripting commands. Each server runs as an isolated child process on its own port.

### Persistence and replication with Redis

```sh
RR_REFERENCE=/usr/local/bin/redis-server \
RR_BIN=target/release/rr-node \
python3 tools/recovery.py
```

| Direction | Checked |
|---|---|
| Redis → Redix | Redis RDB loaded by Redix, including compact encodings and compressed strings. |
| Redix → Redis | Redix RDB loaded by Redis and accepted by `redis-check-rdb`. |
| Redix → Redis | Redix AOF loaded by Redis and accepted by `redis-check-aof`. |
| Redix → Redix | Restart with a new shard count, truncation rejected, expiry preserved. |
| Redix → Redix | Replica full sync, read-only enforcement, atomic live updates, deletes. |
| Redix → Redis | Redis replica of a Redix primary. |
| Redis → Redix | Redix replica of a Redis primary, with `WAIT` and forced reconnect. |

### Cluster, Sentinel, ACL, AOF, and modules

- Three-master Redix cluster: formation, slot assignment, routing, replica replication, failure detection, promotion, recovery after failover, writes on the promoted node, and the old primary rejoining as a replica.
- Mixed Redis and Redix cluster: join, routing both ways, and slot update convergence.
- One and several Sentinels failing over Redix and Redis primary/replica pairs, including a two-Sentinel quorum election.
- ACL v2: rule application, selectors, `ACL SAVE` and `ACL LOAD`, canonical file output that Redis 7.4.7 loads, `ACL DRYRUN`, `ACL LOG`, and re-checks at `EXEC`.
- AOF: RDB-preamble loading with trailing commands, multi-part manifests and appends after load, `redis-check-aof`, and rejection of truncated and corrupt files.
- RDB and `DUMP`/`RESTORE` cross-loading for Streams, hash-field expiry, Functions, and compact encodings.
- A real C module: load, list, unload, replies, command calls from the module, string, hash, and list operations.

### Bounded-clock tests

Integration tests under `crates/*/tests/` cover:

- Contract budgets and rejection of invalid configurations.
- The unknown start state, trust in `synchronized` and `free_running`, fail-closed behavior in other states, stale age, and width overflow.
- Resync tightening, disruption on an empty intersection, reset, epoch advance, and monotonic fencing tokens.
- Strict commit-wait visibility (`earliest > commit_ts`), timeouts, trust lost mid-wait with nothing installed, and monotonic commit timestamps.
- Conservative relative TTLs, absolute deadlines inside the uncertainty band, lower-bound `PTTL`, irreversible expiry, and no resurrection after clock changes.
- Held keys with deadlines, allowed destruction, plain keys unaffected, atomic `EXEC` rejection, `WATCH` expiry conflicts, and recovery after sync.
- Stream auto-ID upper bounds, clamping after larger explicit IDs, sequence overflow, and explicit IDs while untrusted.
- Lease acquire, renew, release, and inspect; conflicts; strict expiry handoff; token monotonicity; untrusted lease rejection.
- RDB and AOF load holding and live replication of deadlines while the replica clock is untrusted.
- Trace events: interval, state, sync age, commit timestamp, visibility flag, and `earliest` at visibility.

Clock traces are also checked against a trace contract. Valid traces must show trusted states, ordered intervals, strict commit visibility, and fresh syncs. Negative fixtures prove the checker catches early visibility, untrusted claims, overlapping order claims, stale intervals, and clock regressions.

---

Previous: [Bounded-uncertainty clock](13-bounded-time.md) · [All guides](../README.md)
