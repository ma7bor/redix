# Capabilities

> **What you will learn:** what Redix supports, how each feature was tested against Redis 7.4.7 and the 8.12 profiles, and where Redix goes further than Redis.

```mermaid
mindmap
  root((Redix))
    Protocol
      RESP2 and RESP3
      Pipelining
      TLS
    Data
      Strings and bitmaps
      Lists, sets, hashes, sorted sets
      HyperLogLog and geo
      Streams and consumer groups
    Durability
      RRJ1 journal
      RDB
      AOF and manifests
    Availability
      PSYNC replication
      Cluster
      Sentinel
    Programmability
      Lua 5.1
      Functions
      C modules
    Control
      ACL v2
      Bounded clock
      Fencing leases
```

## Feature matrix

| Capability | Redix | Tested with Redis 7.4.7 / 8.12.2 |
|---|:---:|---|
| RESP2 and RESP3, pipelining, binary keys and values | ✅ | Response-by-response comparison |
| Strings, bitmaps, bitfields, lists, sets, hashes, sorted sets | ✅ | Response-by-response comparison |
| HyperLogLog, geospatial indexes, Streams, consumer groups | ✅ | Response-by-response comparison |
| 8.12 hash and stream extensions: `HSETEX`/`HGETEX`/`HGETDEL`, `XACKDEL`/`XDELEX`/`XNACK`/`XCFGSET` | ✅ | 8.12 profile tests; stream extensions differential-tested against 8.12.2 |
| Expiration, `TTL` and `PTTL`, `WATCH`/`MULTI`/`EXEC`/`DISCARD` | ✅ | Response-by-response comparison |
| Hash-field expiry: `HEXPIRE`/`HPEXPIRE`/`HTTL`/`HPTTL`/`HPERSIST` | ✅ | Response-by-response comparison, metadata across RDB/AOF |
| Redis compatibility profiles: `7.4.7`, `8.12.0`, `8.12.1`, `8.12.2` | ✅ | Profile-gated metadata and commands; 8.12 additions tested with 8.12.2 |
| Blocking list and sorted-set commands | ✅ | Response-by-response comparison |
| Pub/Sub channels, patterns, shard channels | ✅ | Response-by-response comparison |
| Lua 5.1, `SCRIPT`, `EVAL`, `EVALSHA`, server API | ✅ | Compatible behavior |
| Functions: `FUNCTION`, `FCALL`, `FCALL_RO` | ✅ | RDB and `DUMP` cross-load |
| Native RRJ1 journal | ✅ | Redix-native; crash and truncation tests |
| RDB snapshots, `DUMP`/`RESTORE`, compact encodings, Streams | ✅ | Cross-load in both directions |
| AOF effects, multi-part manifests, RDB-preamble AOF | ✅ | `redis-check-aof` and reload in Redis |
| Replication: `PSYNC`, `FULLRESYNC`, `CONTINUE`, `WAIT`, `WAITAOF`, local AOF sync tracking, replica FACK, `REPLICAOF` | ✅ | Redix and Redis as primary and replica, both ways |
| Cluster bus, slots, migration, election, failover | ✅ | Mixed Redis and Redix clusters |
| Sentinel monitoring, quorum, election, failover | ✅ | Automatic failover of Redis and Redix primaries |
| ACL v2 selectors, key permissions, ACL files, `DRYRUN`, `LOG` | ✅ | ACL files and rules load in both servers |
| TLS listener and client certificates | ✅ | TLS handshake and client-certificate tests |
| C modules: commands, keys, types, RDB I/O | ✅ | A real C module, loaded and exercised end to end |
| Bounded-uncertainty clock, commit-wait, fencing leases | ✅ | Redix-only; interval, trace, and replication tests |

## Beyond Redis

Three things Redix does that Redis does not:

| Feature | What it gives you | Guide |
|---|---|---|
| Bounded-uncertainty clock | Expiry, Stream IDs, and commit visibility decided from a `[earliest, latest]` interval. A key never expires early because a clock jumped. | [Bounded-uncertainty clock](../deep-dives/13-bounded-time.md) |
| `REDIX.LOCK` fencing leases | Distributed locks with monotonic fencing tokens. A paused former holder cannot write after its lease moved on. | [Leases](../deep-dives/13-bounded-time.md#redixlock) |
| Native RRJ1 journal | Every acknowledged write is checksummed and synced before the reply. A damaged file stops startup instead of loading partial data. | [Persistence](../operate/06-persistence.md#native-rrj1-journal) |

## By area

### Data types and protocol

- Command families for strings, bitmaps and bitfields, lists, sets, sorted sets, hashes, HyperLogLog, geospatial indexes, and Streams with consumer groups and pending entry lists.
- Hash-field expiry with absolute deadlines, RDB/AOF metadata preservation, and 8.12 `HSETEX`/`HGETEX`/`HGETDEL` extensions.
- Compatibility profiles selected with `--redis-compat-version` (`7.4.7` default, or `8.12.0`–`8.12.2`) that gate command metadata, `INFO redis_version`, and the 8.12 command surface.
- Memory accounting and `maxmemory` enforcement with `noeviction`, `allkeys-{lru,lfu,random}`, and `volatile-{lru,lfu,random,ttl}` policies; evictions commit atomically with the triggering command and survive journal/AOF/replication.
- RESP3 maps, sets, doubles, booleans, big numbers, verbatim strings, attributes, and push messages.
- Blocking commands: `BLPOP`, `BRPOP`, `BLMOVE`, `BRPOPLPUSH`, `BLMPOP`, `BZPOPMIN`, `BZPOPMAX`, `BZMPOP`.
- Streams: explicit and `*` IDs, `XREAD`, `XREADGROUP`, `XACK`, `XPENDING`, `XCLAIM`, `XAUTOCLAIM`, `XINFO`, `XSETID`, trimming, and the 8.12 `XACKDEL`, `XDELEX`, `XNACK`, and `XCFGSET` extensions.

### Durability

- RRJ1 journal with per-batch CRC32 and `sync_data` before acknowledgement.
- RDB with compact encodings, compressed strings, Streams, hash-field expiry, Functions, and module payloads.
- AOF as single files, RDB-preamble files, or multi-part manifests.
- Deadlines are stored as absolute times and Stream IDs as concrete IDs, so data survives a change of `--shards`.

### Availability

- Replication with backlog, offsets, `REPLCONF ACK`/`GETACK`, `WAIT` replica acknowledgements, `WAITAOF` local AOF sync and replica FACK tracking, and read-only replicas.
- Cluster mode with CRC16 slots, hash tags, `MOVED`/`ASK`, `MIGRATE`, gossip, failure detection, replica election, and old-primary rejoin.
- Sentinel with hello discovery, SDOWN and ODOWN, leader election, replica promotion, reconfiguration, and notification scripts.

### Programmability

- Lua 5.1 with `cjson`, `cmsgpack`, `bit`, `struct`, and a restricted `os.clock`; sandboxed globals with time and memory limits.
- Functions, persisted in RDB and replicated.
- C modules loaded with `MODULE LOAD`, with command registration, key APIs, custom data types, and RDB callbacks.

### Security

- ACL v2: users, SHA-256 password hashes, command, category, and subcommand rules, `%R~`/`%W~` key patterns, channel patterns, and selectors.
- ACL files saved atomically; permissions re-checked at `EXEC`; denials recorded in `ACL LOG`.
- TLS with optional client-certificate authentication.

---

Previous: [Configuration reference](02-configuration.md) · Next: [Command reference notes](04-commands.md) · [All guides](../README.md)
