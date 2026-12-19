# Changelog

All notable changes to Redix are recorded in this file. The format follows Keep a Changelog and semantic versioning.

## [1.0.1] - 2026-12-19

### Added
- `maxmemory` enforcement and `maxmemory-policy` eviction (`noeviction`, `allkeys-lru`, `allkeys-lfu`, `allkeys-random`, `volatile-lru`, `volatile-lfu`, `volatile-random`, `volatile-ttl`) with runtime `CONFIG SET`, `INFO memory` dataset accounting matching `MEMORY USAGE`, queue-time `MULTI` OOM checks, and atomic journaled/AOF/replicated eviction.
- Redis compatibility profiles via `--redis-compat-version` / `redis-compat-version` (`7.4.7` default, plus `8.12.0`, `8.12.1`, `8.12.2`) with profile-aware command metadata, `INFO redis_version`, and 8.12 command gating.
- Redis 8.12 hash extensions (`HSETEX`, `HGETEX`, `HGETDEL`) and stream extensions (`XACKDEL`, `XDELEX`, `XNACK`, `XCFGSET`).
- Hash-field expiry commands (`HEXPIRE`, `HPEXPIRE`, `HEXPIREAT`, `HPEXPIREAT`, `HTTL`, `HPTTL`, `HEXPIRETIME`, `HPEXPIRETIME`, `HPERSIST`) with RDB/AOF metadata preservation.
- Dated benchmark run data and validated C benchmark clients under `docs/benchmarks/` and `tools/`.

### Changed
- Hardened TrueTime validation, configured trusted states, drift rounding, single-sample sync, commit-wait wakeups, trust-loss handling, and lease fencing.
- Added local AOF prefix sync tracking for `WAIT`/`WAITAOF`, replica ACK versus AOF FACK separation, `GETACK`, and non-blocking transaction/script behavior.
- Optimized request hot paths with borrowed 64-byte stack frames, zero-allocation plain GET/SET fast paths, one open-addressed table per shard with hash reuse, word comparisons, and reused string capacity.
- Reduced borrowed GET/SET hot-path assembly with branchless three-byte command matching, cached client readiness, a single engine fast-path gate, and outlined string replacement to keep `process_chunk` compact; request-loop size dropped from 15,456 to 9,680 bytes.
- Added zero-copy large-value GET replies (≥16 KiB) using `Arc`-backed entries and vectored writes (`writev`), plus fat LTO/single-codegen-unit release builds.
- Updated benchmark documentation and SVGs with the 20 December 2026 measurements under sustained background load: GET 665,733 req/s (3.61×), SET 493,200 req/s (4.77×), and 80/20 mixed 595,899 req/s (4.16×).

### Fixed
- Corrected `XACK` arity, missing-key/group validation, all-or-nothing removal, duplicate handling, and PENDING consistency.
- Preserved hash-field expiry metadata across mutations, `DUMP`/`RESTORE`, RDB, and AOF paths.
- Added regression coverage for compatibility profiles, hash expiry, stream extensions, WAIT/WAITAOF sync, TrueTime guarantees, and memory accounting/eviction.

## [1.0.0] - 2026-12-17
Initial Release
