<p align="center">
  <img src="docs/assets/repo/logo.png" alt="Redix" width="240" />
</p>

<h1 align="center">Redix</h1>

<p align="center">
  <strong>A blazing-fast, Redis-compatible server written in Rust for mission-critical distributed systems. Up to 8.53× the throughput of Redis in the measured SET workload, with shard-per-core execution, bounded-uncertainty time, and strict durability.</strong>
</p>

<p align="center">
  <a href="https://github.com/DrHazemAli/redix/stargazers"><img alt="GitHub stars" src="https://img.shields.io/github/stars/DrHazemAli/redix?style=social"></a>
  <a href="https://github.com/DrHazemAli/redix/fork"><img alt="GitHub forks" src="https://img.shields.io/github/forks/DrHazemAli/redix?style=social"></a>
  <a href="https://github.com/DrHazemAli/redix/watchers"><img alt="GitHub watchers" src="https://img.shields.io/github/watchers/DrHazemAli/redix?style=social"></a>
</p>

<p align="center">
  <a href="https://github.com/DrHazemAli/redix"><img alt="Star Redix on GitHub" src="https://img.shields.io/badge/%E2%AD%90%20Star-Redix-181717?style=for-the-badge&logo=github&logoColor=white"></a>
  <a href="https://twitter.com/intent/tweet?text=Redix%3A%20a%20blazing-fast%20Redis-compatible%20server%20in%20Rust%20with%20shard-per-core%20execution%20and%20TrueTime-style%20bounded%20clocks&url=https%3A%2F%2Fgithub.com%2FDrHazemAli%2Fredix"><img alt="Share on X" src="https://img.shields.io/badge/Share-X-000000?style=for-the-badge&logo=x&logoColor=white"></a>
  <a href="https://www.linkedin.com/sharing/share-offsite/?url=https%3A%2F%2Fgithub.com%2FDrHazemAli%2Fredix"><img alt="Share on LinkedIn" src="https://img.shields.io/badge/Share-LinkedIn-0A66C2?style=for-the-badge&logo=linkedin&logoColor=white"></a>
</p>

<p align="center">
  <a href="https://www.rust-lang.org/"><img alt="Rust 2024" src="https://img.shields.io/badge/Rust-2024-orange?style=flat-square&logo=rust&logoColor=white"></a>
  <a href="https://github.com/DrHazemAli/redix/actions/workflows/ci.yml"><img alt="CI" src="https://img.shields.io/badge/Checks-PASS-brightgreen?logo=github&logoColor=white"></a>
  <a href="LICENSE"><img alt="Redix Sustainable Use License 1.0" src="https://img.shields.io/badge/license-RSU%201.0-blue?style=flat-square"></a>
  <img alt="Redis-compatible" src="https://img.shields.io/badge/Redis--compatible-RESP2%20%7C%20RESP3-ff2bd6?style=flat-square">
  <img alt="TrueTime" src="https://img.shields.io/badge/Clock-Bounded%20uncertainty-9dff00?style=flat-square">
</p>

<p align="center">
  <a href="https://github.com/DrHazemAli/well-architected"><img alt="WAES 1.0 mission-critical verification" src="docs/assets/repo/waes-mission-critical-badge.svg" width="220"></a>
</p>

<p align="center">
  <a href="https://www.producthunt.com/products/redix-2?embed=true&amp;utm_source=badge-featured&amp;utm_medium=badge&amp;utm_campaign=badge-redix-2" target="_blank" rel="noopener noreferrer"><img alt="Redix - The Redis-compatible data server built for multicore speed | Product Hunt" width="250" height="54" src="https://api.producthunt.com/widgets/embed-image/v1/featured.svg?post_id=1376513&amp;theme=light&amp;t=1798036888546"></a>
</p>

---

<strong>
<h3 align="center">What is Redix</h3></strong>

<p align="center"><strong>A Redis-compatible in-memory data server, written in Rust,<br>for workloads where every write and every millisecond counts.</strong></p>

<p align="center">
  <img src="docs/assets/repo/pillars.svg" alt="Drop-in: your Redis clients and redis-cli work unchanged. Faster: up to 8.53x Redis SET throughput and up to 2.04x faster 1 MiB reads. Safer: no lost writes, no early expiry, fenced locks. One binary: server, replica, cluster node, or Sentinel." width="100%">
</p>

<h3 align="center" style="padding: 12px">What only Redix gives you</h3>

| Guarantee | What it means in practice | Learn more |
|---|---|---|
| **Locks that stay safe when a worker freezes** | `REDIX.LOCK` returns a fencing token that only goes up. If a worker stalls in a GC pause and its lease moves on, the storage it writes to rejects the stale token. | [Leases](docs/deep-dives/13-bounded-time.md#redixlock) |
| **TTLs never cut short by a clock jump** | A key expires only when even the earliest possible time is past its deadline. When the clock cannot be trusted, Redix refuses instead of guessing. Sessions are not logged out early after an NTP correction. | [Bounded time](docs/deep-dives/13-bounded-time.md#expiry-and-ttls) |
| **Spanner-style commit ordering** | With commit-wait on, a write becomes visible only once its timestamp is certainly in the past. If write A is acknowledged before write B starts, A is ordered first. | [Commit-wait](docs/deep-dives/13-bounded-time.md#commit-wait) |
| **No acknowledged write is lost** | In journal and AOF mode every write is on disk before the reply, with concurrent writes sharing one sync. A setup that syncs once per second can lose up to a second of acknowledged writes; Redix cannot. A damaged file stops startup instead of loading part of your data. | [Persistence](docs/operate/06-persistence.md) |

Two more things hold all of this together:

- **One recorded write, applied everywhere.** Scripts, modules, and transactions produce their changes once. Replicas and crash recovery apply those changes and never re-run anything, so they cannot drift apart.
- **Built to be checked.** CI rejects any crate dependency outside a reviewed policy, `unsafe` code is confined to the module crate, and the clock can write an audit log of every time-based decision it makes.

## Why this repository exists

Redix exists for the hard part of systems engineering: the place where ultra-high performance and strict data correctness must live together.

In distributed, multi-core, mission-critical systems, 1 ms matters. A clock drift can expire the wrong session. A persistence shortcut can turn into a silent data loss. A global lock can erase the benefit of every extra core you bought. Redix was built to answer those failures directly, not to decorate them.

This repository is for teams that need:

- **High throughput without hand-waving.** Shared-nothing, shard-per-core execution that is designed for modern CPUs.
- **Strict correctness under pressure.** Absolute TTL, fail-closed durability, and transaction semantics that stay visible when the system is busy.
- **Evidence, not vibes.** Public docs, reproducible commands, and benchmark numbers you can verify yourself.
- **A professional Redis alternative for critical workloads.** The goal is not “Rust is magical.” The goal is architecture that earns its speed.

Rust is the implementation language. Architecture is the reason this project exists. The [Author's note](AUTHOR-NOTE.md) explains why, and why time came first.

Redix is a single-binary Redis-compatible server. It speaks RESP2 and RESP3, persists to native journals and Redis-compatible RDB/AOF formats, replicates with PSYNC, forms Cluster and Sentinel deployments, enforces ACL v2, and runs Lua scripts and Functions.

Every subsystem is tested against Redis: protocols, persistence, replication, Cluster, Sentinel, ACL, Functions, modules, and bounded-clock behavior.

## Redix at a glance

<table>
  <tr>
    <td width="50%"><a href="docs/start/01-getting-started.md"><img src="docs/assets/repo/redix-1-redix.png" alt="Redix: a Redis-compatible in-memory server, built in Rust. Speaks Redis. Answers faster." width="100%"></a></td>
    <td width="50%"><a href="docs/deep-dives/14-benchmarks.md"><img src="docs/assets/repo/redix-2-benchmark.png" alt="8.53x the SET throughput of Redis, with 6.03x on an 80/20 mix and 5.49x on GET" width="100%"></a></td>
  </tr>
  <tr>
    <td width="50%"><a href="docs/deep-dives/14-benchmarks.md#server-cpu-per-operation"><img src="docs/assets/repo/redix-3-cpu.png" alt="Same core, same 5 microseconds: about 4 SETs on Redis and about 60 on Redix" width="100%"></a></td>
    <td width="50%"><a href="docs/deep-dives/12-architecture.md"><img src="docs/assets/repo/redix-4-architecture.png" alt="Every core gets its own keys: 1 to 64 shards, one lock order for every transaction, no global locks" width="100%"></a></td>
  </tr>
  <tr>
    <td width="50%"><a href="docs/start/03-capabilities.md"><img src="docs/assets/repo/redix-5-compatible.png" alt="A redis-cli session against Redix: 114 of 114 replies identical to Redis" width="100%"></a></td>
    <td width="50%"><a href="docs/deep-dives/13-bounded-time.md"><img src="docs/assets/repo/redix-6-time.png" alt="Every clock is wrong. Redix knows by how much: a key expires only when even the earliest possible time is past its deadline" width="100%"></a></td>
  </tr>
  <tr>
    <td width="50%"><a href="docs/operate/06-persistence.md"><img src="docs/assets/repo/redix-7-durability.png" alt="When Redix says OK, it means it: in journal mode every confirmed write is already on disk" width="100%"></a></td>
    <td width="50%"><a href="docs/start/01-getting-started.md"><img src="docs/assets/repo/redix-8-install.png" alt="One command, then PONG: install Redix, start it, and ping it" width="100%"></a></td>
  </tr>
</table>

## Quick start

<p align="center">
  <img src="docs/assets/repo/quick-start.svg" alt="Install Redix with one command, start it, and get PONG back" width="100%">
</p>

```sh
curl -fsSL https://raw.githubusercontent.com/DrHazemAli/redix/main/install.sh | sh
rr-node --journal ~/.redix/data.rrj
```

The installer works on Ubuntu, Debian, Fedora, Arch, Alpine, and macOS. It sets up Rust if needed, builds `rr-node`, and puts it in `~/.local/bin`. On Windows, run it from PowerShell and it installs into WSL:

```powershell
irm https://raw.githubusercontent.com/DrHazemAli/redix/main/install.ps1 | iex
```

Prefer containers? `docker compose up -d` starts the same server on port 6380.

Configuration files, TLS, ACL, Cluster, Sentinel, Docker, and Kubernetes are covered in [Getting started](docs/start/01-getting-started.md), the [Configuration reference](docs/start/02-configuration.md), and the [Deployment guide](docs/operate/05-deployment.md).

## Run it beside what you have

Redix is wire-compatible, so it can join an existing Redis deployment instead of replacing it in one step:

- A Redix replica can follow a Redis primary, and a Redis replica can follow a Redix primary.
- Redis and Redix nodes can share one cluster and route keys to each other.
- The same Sentinel can watch and fail over either.
- RDB and AOF files load in both directions.

Add Redix next to your current servers, compare it under real traffic, and move over when you are ready. See [Replication](docs/operate/07-replication.md) and [Cluster and Sentinel](docs/operate/08-cluster-sentinel.md).

## Benchmarks

<p align="center">
  <img src="docs/assets/repo/benchmarks-2026-12-23.svg" alt="Animated benchmark illustration with requests flowing into Redix and throughput bars rising" width="100%">
</p>

Benchmarks conducted on **23 December 2026** under sustained background load on an Intel Core i9-9880H workstation (8 physical cores / 16 threads, 16 GB RAM, macOS 15.7.5) using a validated C pipeline client, 64-byte values over loopback TCP, with release builds (`lto = "fat"`, `codegen-units = 1`) and Redix at `--shards 16`. Figures are median requests per second across 5 alternating paired trials of 3,000,000 timed operations per configuration and workload; host load at start was `3.54 4.69 5.45`.

| Configuration | Workload | Redis 7.4.7 | Redix 1.0.1 | Ratio |
|---|---|---:|---:|---:|
| 1c-P256 | GET | 1,133,178 | 6,222,943 | **5.49×** |
| 1c-P256 | SET | 721,159 | 6,152,218 | **8.53×** |
| 1c-P256 | 80/20 mixed | 930,099 | 5,606,292 | **6.03×** |
| 16c-P16 | GET | 708,935 | 2,648,934 | **3.74×** |
| 16c-P16 | SET | 573,638 | 2,655,015 | **4.63×** |
| 16c-P16 | 80/20 mixed | 661,946 | 2,610,037 | **3.94×** |

Every benchmark reply was validated by the client with **zero validation failures**. Server user CPU per operation was **0.041 µs GET / 0.050 µs SET** for Redix at 1c-P256 versus **0.732 µs / 1.202 µs** for Redis; at 16c-P16 it was **0.150 µs GET / 0.185 µs SET** for Redix versus **0.955 µs / 1.332 µs** for Redis. On this host, a no-op loopback responder measured roughly 2.45–2.55M req/s under the 16c-P16 protocol and roughly 4.9–6.8M req/s under the 1c-P256 protocol. The 16c-P16 Redix results are at the local loopback ceiling, and the 1c-P256 results approach their separate single-connection ceiling.

For large reads, values ≥16 KiB use a zero-copy vectored write path: 1 MiB GET measured **3.38–5.84 GB/s** for Redix versus **2.24–3.08 GB/s** for Redis (**1.46–2.04×**).

Benchmark data: 23 December Redis comparison [JSON](docs/benchmarks/2026-12-23-redis-vs-redix.json) · [CSV](docs/benchmarks/2026-12-23-redis-vs-redix.csv); 20 December Redis comparison [JSON](docs/benchmarks/2026-12-20-redis-vs-redix.json) · [CSV](docs/benchmarks/2026-12-20-redis-vs-redix.csv) · [TXT](docs/benchmarks/2026-12-20-redis-vs-redix.txt); canary-vs-current fast-path pair [JSON](docs/benchmarks/2026-12-20-fastpath.json) · [CSV](docs/benchmarks/2026-12-20-fastpath.csv) · [TXT](docs/benchmarks/2026-12-20-fastpath.txt); original saved run [JSON](docs/benchmarks/2026-12-20.json) · [64-byte CSV](docs/benchmarks/2026-12-20.csv) · [large-read CSV](docs/benchmarks/2026-12-20-large-read.csv). Benchmark client sources: [benchmark_client.c](tools/benchmark_client.c), [bulk_read_client.c](tools/bulk_read_client.c).

### 20 December 2026 run

Benchmarks conducted on **20 December 2026** under sustained background load on an Intel Core i9-9880H workstation (8 physical cores / 16 threads, 16 GB RAM, macOS 15.7.5) using a validated C pipeline client, 64-byte values over loopback TCP, with release builds (`lto = "fat"`, `codegen-units = 1`) and Redix at `--shards 16`. Figures are median requests per second across 5 alternating paired trials of 3,000,000 timed operations per configuration and workload; host load at start was `5.86 6.41 5.69`.

| Configuration | Workload | Redis 7.4.7 | Redix 1.0.1 | Ratio |
|---|---|---:|---:|---:|
| 1c-P256 | GET | 1,201,932 | 6,176,614 | **5.14×** |
| 1c-P256 | SET | 840,045 | 6,489,405 | **7.73×** |
| 1c-P256 | 80/20 mixed | 871,841 | 4,694,740 | **5.38×** |
| 16c-P16 | GET | 687,126 | 2,478,180 | **3.61×** |
| 16c-P16 | SET | 565,433 | 2,639,778 | **4.67×** |
| 16c-P16 | 80/20 mixed | 640,039 | 2,448,692 | **3.83×** |

### I/O

How fast payload bytes move between a client and the server: 4 connections, one request at a time each, measured on 23 December 2026 on the same workstation. Medians of 5 paired trials, every reply checked, zero failures.

| Operation | Value size | Redis GB/s | Redix GB/s | Ratio |
|---|---:|---:|---:|---:|
| GET | 1 KiB | 0.10 | 0.13 | **1.34×** |
| GET | 16 KiB | 1.11 | 1.87 | **1.69×** |
| GET | 64 KiB | 2.70 | 4.85 | **1.79×** |
| GET | 1 MiB | 4.29 | 7.54 | **1.76×** |
| SET | 1 KiB | 0.09 | 0.14 | **1.52×** |
| SET | 16 KiB | 1.27 | 1.97 | **1.55×** |
| SET | 64 KiB | 3.26 | 4.72 | **1.45×** |
| SET | 1 MiB | 4.77 | 6.32 | **1.33×** |

With every write synced to disk before the reply, the disk sets the pace and both servers run close to each other. The [I/O results](docs/deep-dives/14-benchmarks.md#io) include those runs, system calls and CPU per request. Raw trials: [JSON](docs/benchmarks/2026-12-23-io.json). Run it yourself with [io_benchmark.py](tools/io_benchmark.py) and [io_client.c](tools/io_client.c).

Open the [interactive benchmark visualization](docs/assets/repo/concurrency.svg) for neon line-chart views, or read the [full benchmark details](docs/deep-dives/14-benchmarks.md#results).

## Documentation

The guides read as one path, from a first run to how Redix is built. Start at the [documentation index](docs/README.md) or jump in:

| Start | Operate | Extend | Deep dives |
|---|---|---|---|
| [Getting started](docs/start/01-getting-started.md) | [Deployment guide](docs/operate/05-deployment.md) | [Scripting and Functions](docs/extend/10-scripting.md) | [Architecture overview](docs/deep-dives/12-architecture.md) |
| [Configuration reference](docs/start/02-configuration.md) | [Persistence and recovery](docs/operate/06-persistence.md) | [C modules](docs/extend/11-modules.md) | [Bounded-uncertainty clock](docs/deep-dives/13-bounded-time.md) |
| [Capabilities and feature matrix](docs/start/03-capabilities.md) | [Replication](docs/operate/07-replication.md) | | [Benchmarks](docs/deep-dives/14-benchmarks.md) |
| [Command reference notes](docs/start/04-commands.md) | [Cluster and Sentinel](docs/operate/08-cluster-sentinel.md) | | |
| | [ACL v2 and TLS](docs/operate/09-security.md) | | |

Also read the [Author's note](AUTHOR-NOTE.md) and the [Changelog](CHANGELOG.md).

## Run the tests

```sh
sh tools/verify.sh
```

The checks cover formatting, clippy, workspace tests, crate boundaries, protocol and concurrency tests, recovery, and bounded-clock behavior.

## Contributing, security, and license

Contributions are welcome. Good places to start are command coverage against Redis, client library compatibility tests, and the docs. If Redix is useful to you, [star the repository](https://github.com/DrHazemAli/redix) so more engineers find it, and share it with the people who run Redis in production.

See [CONTRIBUTING.md](CONTRIBUTING.md), [SECURITY.md](SECURITY.md), and [LICENSE](LICENSE). Redix is licensed under the Redix Sustainable Use License 1.0 (`LicenseRef-Redix-Sustainable-Use-1.0`). Copyright © 2026 DrHazem Ali.

---

<p align="center">
  <sub>Built and maintained by <a href="https://github.com/DrHazemAli">Hazem Ali</a>.
  If Redix saves you a millisecond, star the repository or contribute one back.</sub>
</p>
