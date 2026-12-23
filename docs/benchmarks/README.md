# Redix benchmark data

This directory stores timestamped, machine-readable benchmark runs used in the documentation. Each run records the measurement date, host details, exact protocol, software revisions, medians, CPU counters, and validation results; where raw trial rows are not included, the JSON records `raw_trial_rows_saved: false` and preserves the captured summary output instead.

## 2026-12-20

- Run date: **20 December 2026** (`2026-12-20T10:15:28Z`, local `2026-12-20T12:15:28+0200`) under sustained background load
- Host: Intel Core i9-9880H (8 physical cores / 16 threads), 16 GB RAM, macOS 15.7.5
- Redis reference: `/usr/local/bin/redis-server` 7.4.7
- Redix: version 1.0.1, `target/release/rr-node`, built from a clean 1.0.1 tree; release profile with `lto = "fat"` and `codegen-units = 1`; binary SHA-256 `9ca79a35b298ce661f83cc0be589dc48c0fd485834ac678240f8e694b1eb6def` and build-input snapshot SHA-256 `b299aca5532fa618ea4f1ddcaed246c130352be664ae260d88415820aaace734` recorded in the JSON
- Protocol (64-byte workload): 16 clients, pipeline depth 16, 1,024 keys, 64-byte values, loopback TCP, memory-only, legacy clock, Redix `--shards 16`; 4,096 warmup operations per connection; 3 alternating trials of 2,000,000 timed operations per server and workload; every reply validated
- Protocol (large-read workload): 1 MiB GET on a preloaded key, 400 timed requests per trial, 3 alternating trials per `(clients, pipeline)` pair, sparse first/last byte validation
- Validation: zero reply errors across all saved trials

### Files

| File | Contents |
|---|---|
| `2026-12-20.json` | Complete run: metadata, timestamps, host/software versions, hashes, protocol, medians, raw 64-byte and large-read trial rows |
| `2026-12-20.csv` | Raw 64-byte trials with date columns, throughput, server user/sys CPU, instructions, cycles, and client CPU |
| `2026-12-20-large-read.csv` | Raw 1 MiB GET trials with date columns, requests/s, and payload GB/s |

The benchmark client sources live in `tools/benchmark_client.c` and `tools/bulk_read_client.c`; both are validated C clients compiled with `cc -O3 -pthread`.


## 2026-12-20 fast-path optimization pair

- Run date: **20 December 2026** (`2026-12-20T19:44:52Z`, local `2026-12-20T21:44:52+0200`)
- Host: Intel Core i9-9880H (8 physical cores / 16 threads), 16 GB RAM, macOS 15.7.5
- Baseline: canary `8956fd7`, binary `.tmp/base-target/release/rr-node`, SHA-256 `9e181f5a4c38813e69d74123fe1bcf588dd7adc504726ff386219775f7a87827`
- Current: `b0bd1b779f6d6b5022ed150030e951b894e772fa` plus dirty working-tree diff SHA-256 `7f68e4bc96a9e0bfb26acd6d9b6da7b57b7da7159158b0315855a44555315bc2`; binary `target/release/rr-node`, SHA-256 `0120cfdb7e54e67b1b5b2bdd1c402f37514c8c6d0c23f23b71ddf662880489c7`
- Protocol: validated C loopback client, 1,024 keys, 64-byte values, `--shards 16`, memory-only, legacy clock; 5 alternating paired trials of 3,000,000 timed operations per `(configuration, workload)`; zero reply errors
- Configurations: `1c-P256` (1 client, pipeline 256) and `16c-P16` (16 clients, pipeline 16)
- Files: `2026-12-20-fastpath.json` (structured summary + provenance), `2026-12-20-fastpath.csv` (summary rows), `2026-12-20-fastpath.txt` (verbatim captured output)
- Note: `raw_trial_rows_saved` is false for this capture; the summary output is preserved exactly.

### Interpretation note

This run was conducted under sustained background load. On this host, a no-op loopback responder measured roughly 2.45–2.55M req/s under the 16c-P16 protocol and roughly 4.9–6.8M req/s under the 1c-P256 protocol. The 16c-P16 Redix results are at the local loopback ceiling, and the 1c-P256 results approach their separate single-connection ceiling. The 16c-P16 Redix wall-clock ratios in this run are therefore limited by the local loopback round-trip/scheduling ceiling rather than server user-space work; the saved JSON records per-operation server user and system CPU so the lower Redix user-space cost (0.047 µs GET / 0.050 µs SET versus Redis 0.700 µs / 1.053 µs at 1c-P256; 0.193 µs / 0.207 µs versus 0.990 µs / 1.347 µs at 16c-P16) can be checked directly.

## 2026-12-20 Redis vs Redix fast-path bench

- Run date: **20 December 2026** (`2026-12-20T19:55:00Z` UTC, local `2026-12-20T21:55:00+0200`); host: Intel Core i9-9880H (8 physical / 16 logical cores), 16 GB RAM, macOS 15.7.5
- Redis: `/usr/local/bin/redis-server` 7.4.7 (`--bind 127.0.0.1 --port PORT --dir TMP --save '' --appendonly no`)
- Redix: `target/release/rr-node --port PORT --shards 16`, release `lto = "fat"`, `codegen-units = 1`; binary SHA-256 `0120cfdb7e54e67b1b5b2bdd1c402f37514c8c6d0c23f23b71ddf662880489c7`
- Source state: commit `b0bd1b779f6d6b5022ed150030e951b894e772fa` with dirty working-tree diff SHA-256 `7f68e4bc96a9e0bfb26acd6d9b6da7b57b7da7159158b0315855a44555315bc2`
- Protocol: validated C loopback client, 1,024 keys, 64-byte values, memory-only, legacy clock; 5 alternating paired trials of 3,000,000 timed operations per `(configuration, workload)`; zero reply errors; host load at start `5.86 6.41 5.69`
- Configurations: `1c-P256` and `16c-P16`; Redis vs Redix medians: 1c-P256 GET 6.18M vs 1.20M (5.14×), SET 6.49M vs 0.84M (7.73×), Mixed 4.69M vs 0.87M (5.38×); 16c-P16 GET 2.48M vs 0.69M (3.61×), SET 2.64M vs 0.57M (4.67×), Mixed 2.45M vs 0.64M (3.83×)
- Files: `2026-12-20-redis-vs-redix.json`, `2026-12-20-redis-vs-redix.csv`, `2026-12-20-redis-vs-redix.txt`

## 2026-12-23 Redis vs Redix

- Run date: **23 December 2026** (`2026-12-23T16:00:47Z` UTC, local `2026-12-23T18:00:47+0200`); host: Intel Core i9-9880H (8 physical / 16 logical cores), 16 GB RAM, macOS 15.7.5; host load at start `3.54 4.69 5.45`
- Redis: `/usr/local/bin/redis-server` 7.4.7 (`--bind 127.0.0.1 --port PORT --dir TMP --save '' --appendonly no`)
- Redix: `rr-node --port PORT --shards 16`, release `lto = "fat"`, `codegen-units = 1`; commit `9a5a05ad6a21ed3fa63427a2a9e2bf8d56428435`; binary SHA-256 `9951a2f7d1ce3a3e3856c0be64542b9476959507baee20bcfc960e18c199594f`
- Protocol: validated C loopback client, 1,024 keys, 64-byte values, memory-only, legacy clock; 5 alternating paired trials of 3,000,000 timed operations per `(configuration, workload)`; zero reply errors
- Medians: 1c-P256 GET 6.22M vs 1.13M (5.49×), SET 6.15M vs 0.72M (8.53×), Mixed 5.61M vs 0.93M (6.03×); 16c-P16 GET 2.65M vs 0.71M (3.74×), SET 2.66M vs 0.57M (4.63×), Mixed 2.61M vs 0.66M (3.94×)
- Files: `2026-12-23-redis-vs-redix.json` (medians, and every raw trial under `raw_trials`), `2026-12-23-redis-vs-redix.csv` (raw trials)

## 2026-12-23 I/O

- Run date: **23 December 2026** (local `2026-12-23T17:21:10+0200`); host: Intel Core i9-9880H (8 physical / 16 logical cores), 16 GB RAM, macOS 15.7.5; host load at start `3.72 5.16 4.93`
- Redis: `/usr/local/bin/redis-server` 7.4.7; durable runs use `--appendonly yes --appendfsync always`
- Redix: `rr-node --shards 16`, release `lto = "fat"`, `codegen-units = 1`; durable runs add `--aof` or `--journal`; binary SHA-256 `f14afc0daca556f99ad0543261189581a7b2c6e3215e58367d59b26ef6bf4e53`
- Protocol: 5 paired trials of 0.5 seconds per case with alternating server order, pipeline depth 1, loopback TCP. Payload cases use 4 clients and 1 KiB, 16 KiB, 64 KiB and 1 MiB values; durable cases use 64-byte SET with 1, 16 and 64 clients
- Validation: SET replies in full; GET replies by length, framing, one byte in every 4 KiB, and the last byte; zero failures
- Files: `2026-12-23-io.json` (medians, and every raw trial under `rows`). Sources: `tools/io_benchmark.py`, `tools/io_client.c`
