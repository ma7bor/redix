# Changelog

All notable changes to Redix are recorded in this file. The format follows Keep a Changelog and semantic versioning.

## [Unreleased]

### Fixed
- The server keeps running when it cannot start a client thread or accept a connection, for example at the system's thread or file limit. Either failure used to stop the whole process. A client that gets no thread receives an error, or a TLS alert on the TLS port.

## [1.0.1] - 2026-12-23

### Added
- Redis comparison of 23 December 2026: 1c-P256 GET 6,222,943 req/s (5.49×), SET 6,152,218 req/s (8.53×) and 80/20 mixed 5,606,292 req/s (6.03×), with raw trials in `docs/benchmarks/2026-12-23-redis-vs-redix.json`.
- I/O benchmark against Redis covering payload throughput, durable writes, system calls and CPU per operation, with raw trials in `docs/benchmarks/2026-12-23-io.json`.
- `maxmemory` enforcement and `maxmemory-policy` eviction (`noeviction`, `allkeys-lru`, `allkeys-lfu`, `allkeys-random`, `volatile-lru`, `volatile-lfu`, `volatile-random`, `volatile-ttl`) with runtime `CONFIG SET`, `INFO memory` dataset accounting matching `MEMORY USAGE`, queue-time `MULTI` OOM checks, and atomic journaled/AOF/replicated eviction.
- Redis compatibility profiles via `--redis-compat-version` / `redis-compat-version` (`7.4.7` default, plus `8.12.0`, `8.12.1`, `8.12.2`) with profile-aware command metadata, `INFO redis_version`, and 8.12 command gating.
- Redis 8.12 hash extensions (`HSETEX`, `HGETEX`, `HGETDEL`) and stream extensions (`XACKDEL`, `XDELEX`, `XNACK`, `XCFGSET`).
- Hash-field expiry commands (`HEXPIRE`, `HPEXPIRE`, `HEXPIREAT`, `HPEXPIREAT`, `HTTL`, `HPTTL`, `HEXPIRETIME`, `HPEXPIRETIME`, `HPERSIST`) with RDB/AOF metadata preservation.
- Dated benchmark run data and validated C benchmark clients under `docs/benchmarks/` and `tools/`.
- Redis compatibility and robustness coverage for scripting/Lua, ACL v2 enforcement, module host rollback/keyspace-event APIs, Sentinel config/script/quorum handling, cluster routing/migration validation, TLS hardening, and bounded-clock behavior.
- Saved paired benchmark captures for 1c-P256 and 16c-P16: canary versus optimized Redix, and optimized Redix versus Redis 7.4.7.

### Changed
- List, hash, set, sorted set and Stream commands read and edit the stored value in place instead of copying it, when no journal, AOF or replica needs the change recorded. `HSET` plus `HDEL` on a 5,000-field hash went from about 1,350 µs to 13 µs of server CPU per command.
- Pipelined TLS replies, replica acknowledgements and `MIGRATE` commands are each sent in one write.
- Large values are received in fewer reads, and from 512 KiB straight into the memory the store keeps.
- Reduced memory per key and per connection.
- Hardened TrueTime validation, configured trusted states, drift rounding, single-sample sync, commit-wait wakeups, trust-loss handling, and lease fencing.
- Added local AOF prefix sync tracking for `WAIT`/`WAITAOF`, replica ACK versus AOF FACK separation, `GETACK`, and non-blocking transaction/script behavior.
- Optimized request hot paths with borrowed 64-byte stack frames, zero-allocation plain GET/SET fast paths, one open-addressed table per shard with hash reuse, word comparisons, and reused string capacity.
- Reduced borrowed GET/SET hot-path assembly with branchless three-byte command matching, cached client readiness, a single engine fast-path gate, and outlined string replacement to keep `process_chunk` compact; request-loop size dropped from 15,456 to 9,680 bytes.
- Added zero-copy large-value GET replies (≥16 KiB) using `Arc`-backed entries and vectored writes (`writev`), plus fat LTO/single-codegen-unit release builds.
- Borrowed GET/SET fast path now uses canonical `FastFrame` parsing, a per-connection cached hash seed, 64-byte aligned slot/cell storage, inline 64-byte `SmallBytes` values, and outlined cold paths. The fast request body is 6,000 bytes / 1,374 instructions with a 312-byte frame.
- Updated benchmark documentation and SVGs with the 20 December 2026 measurements under sustained background load: 1c-P256 GET 6,176,614 req/s (5.14×), SET 6,489,405 req/s (7.73×), and 80/20 mixed 4,694,740 req/s (5.38×); 16c-P16 GET 2,478,180 req/s (3.61×), SET 2,639,778 req/s (4.67×), and 80/20 mixed 2,448,692 req/s (3.83×).

### Fixed
- `GET` replies of 1,000 bytes or more on the fast path start with `$` again. In 1.0.1-canary the first byte was wrong, which clients reject as a protocol error.
- Corrected `XACK` arity, missing-key/group validation, all-or-nothing removal, duplicate handling, and PENDING consistency.
- Preserved hash-field expiry metadata across mutations, `DUMP`/`RESTORE`, RDB, and AOF paths.
- Added regression coverage for compatibility profiles, hash expiry, stream extensions, WAIT/WAITAOF sync, TrueTime guarantees, and memory accounting/eviction.
- Corrected compatibility gaps across scripting, ACLs, modules, Sentinel, cluster, TLS, stream/hash expiry, and persistence while keeping zero reply-validation errors in the saved benchmark runs.

## [1.0.0] - 2026-12-17
Initial Release
