# Persistence and recovery

> **What you will learn:** the three on-disk formats, exactly when a write is durable, and how Redix decides whether a file is safe to load.

Every format stores **resolved effects**: absolute deadlines instead of relative TTLs, concrete Stream IDs instead of `*`, and the state a script produced instead of the script. Recovery never re-runs Lua or asks the clock again, so the data you get back is the data that was acknowledged.

```mermaid
flowchart LR
    W[Write command] --> O[Transaction overlay]
    O --> E[Resolved effects]
    E --> J{Persistence mode}
    J -->|journal| RRJ[(RRJ1 file)]
    J -->|aof| AOF[(AOF / manifest)]
    J -->|rdb| MEM[Memory only until SAVE]
    E --> REP[Replication stream]
    RRJ & AOF --> ACK[Reply to client]
    MEM --> ACK
```

## Choosing a format

| | RRJ1 journal | AOF | RDB |
|---|---|---|---|
| Flag | `--journal path` | `--aof path` | `--rdb path` |
| Durable when | Before the reply | Before the reply | At `SAVE` / `BGSAVE` |
| Readable by Redis 7.4.7 | No | Yes | Yes |
| Corruption handling | Startup refuses the file | Startup refuses the file | Checksum and bounds checks |
| Best for | Strongest guarantees | Moving data to or from Redis | Backups and fast restarts |

A process uses exactly one. Setting two fails at startup with `choose one recovery source`.

## Native RRJ1 journal

```sh
rr-node --journal /var/lib/redix/data.rrj --shards 8
```

### File layout

```text
+--------+-----------------------------------------------------+
| "RRJ1" | record | record | record | ...                      |
+--------+-----------------------------------------------------+

record:
+--------------+--------------------------------+-------------+
| length (u32) | effect batch (bincode encoded) | CRC32 (u32) |
+--------------+--------------------------------+-------------+
```

### Write path

```mermaid
sequenceDiagram
    participant C1 as Client A
    participant C2 as Client B
    participant W as Journal writer
    participant D as Disk
    C1->>W: effect batch
    C2->>W: effect batch
    W->>D: write both records
    W->>D: sync_data
    D-->>W: durable
    W-->>C1: OK
    W-->>C2: OK
```

- One writer thread collects concurrent batches, writes them together, and calls `sync_data` once for the group. Group commit keeps the per-write cost of the sync low under load.
- A client is answered only after its record is on stable storage.
- On startup, every record's length and CRC32 is checked. A truncated or corrupt record stops startup with a journal validation error. Redix will not serve a prefix of your data and call it the whole.
- Records hold absolute deadlines and concrete IDs, so restarting with a different `--shards` value keeps every key and TTL.

## AOF

```sh
# single file
rr-node --aof /var/lib/redix/appendonly.aof

# multi-part manifest
rr-node --aof /var/lib/redix/appendonlydir/appendonly.aof.manifest

# discovery inside dir
rr-node --dir /var/lib/redix --appendonly yes
```

AOF writes go through the same writer and sync as the journal, so they are durable before the reply too.

### Layouts Redix reads

| Layout | Description |
|---|---|
| Single RESP file | `MULTI`/`EXEC` blocks of effects. |
| RDB-preamble file | Starts with an RDB image, followed by RESP commands. |
| Multi-part manifest | A base file (`type b`, RDB or RESP) and incremental files (`type i`), replayed in order. The last incremental file is where new writes go. |

### How effects are encoded

| Effect | AOF command |
|---|---|
| Database switch | `SELECT` |
| Delete | `DEL` |
| String, hash, list, set, sorted set | `SET`, `HSET`, `RPUSH`, `SADD`, `ZADD`, `APPEND` |
| Hash with field TTLs | `RESTORE` with an RDB payload carrying the field deadlines |
| Any key deadline | `PEXPIREAT <absolute ms>` |
| Stream entries and groups | `XADD <concrete id>`, `XGROUP`, `XSETID`, `XCLAIM` |
| Complex typed values | `RESTORE` with an RDB payload |

Redix AOF files pass `redis-check-aof` and load in Redis 7.4.7. Redis manifests and RDB preambles load in Redix, and files Redix appends to afterward still load in both servers.

## RDB snapshots

```sh
rr-node --rdb /var/lib/redix/dump.rdb
redis-cli -p 6380 BGSAVE
redis-cli -p 6380 LASTSAVE
```

`SAVE` and `BGSAVE` write to the configured path. Snapshots are built from a copy of each shard's image, so the live dataset is never mutated by the save. A missing file at startup means an empty dataset; an existing one is loaded.

The codec handles:

- Compact encodings for lists, hashes, sets, and sorted sets.
- Compressed strings, multiple databases, second and millisecond TTL opcodes.
- Streams with entries, groups, consumers, pending entries, `last_id`, `max_deleted_id`, and `entries_added`.
- Hash-field expiry metadata, Function libraries, auxiliary fields, and module types through their callbacks.
- CRC64 checks and strict bounds checks on every length.

### `DUMP` and `RESTORE`

Both use the RDB payload format, so values move between Redix and Redis 7.4.7 in either direction. `RESTORE` accepts `REPLACE`, `ABSTTL`, `IDLETIME`, and `FREQ`.

```sh
payload=$(redis-cli -p 6379 --no-raw DUMP orders:2025)
redis-cli -p 6380 RESTORE orders:2025 0 "$payload" REPLACE
```

## Recovery rules

```mermaid
flowchart TD
    S[Start] --> N{How many recovery sources?}
    N -->|0| E[Empty dataset]
    N -->|more than 1| X[Refuse to start]
    N -->|1| V{Every record valid?}
    V -->|no| X
    V -->|yes| L[Load]
    L --> B{Bounded clock mode?}
    B -->|no| SV[Serve]
    B -->|yes| G[Serve; keys with deadlines wait for the first trusted sync]
```

- A file named explicitly but unreadable is a startup error.
- A truncated journal, corrupt RDB, broken AOF, or bad manifest entry is rejected before the listener opens.
- In bounded clock mode, keys with deadlines are loaded but held until a trusted interval arrives through `REDIX.CLOCK SYNC`. They are never expired on a clock Redix does not trust.

## Migrating from Redis

```mermaid
flowchart LR
    R[(Redis 7.4.7)] -->|BGSAVE| F[dump.rdb]
    R -->|AOF files| A[appendonlydir/]
    F -->|--rdb| X[(Redix)]
    A -->|--aof manifest| X
```

1. Stop writes to Redis, or accept that later writes will not move.
2. Run `BGSAVE` and copy `dump.rdb`, or copy the AOF manifest directory.
3. Start Redix with `--rdb dump.rdb` or `--aof appendonlydir/appendonly.aof.manifest`.
4. Compare `DBSIZE` on both servers, then move clients.

A Redix replica can also follow a Redis primary to watch live traffic before the switch. A promoted replica holds its data in memory, so finish the move with a snapshot load as above when you want Redix's durability.

---

Previous: [Deployment guide](05-deployment.md) · Next: [Replication](07-replication.md) · [All guides](../README.md)
