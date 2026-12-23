# Architecture overview

> **What you will learn:** how a request moves through Redix, how the keyspace is sharded and locked, how the fifteen crates divide the work, and the invariants that hold it together.

## Design principles

1. **Compute once, apply everywhere.** A write produces resolved effects exactly once. The journal, AOF, replicas, and the keyspace all receive the same effects. Nothing downstream re-runs a script or re-reads a clock.
2. **One clock reading per transaction.** Commands, scripts, modules, expiry checks, persistence cutoffs, and replication all see the same time view for one transaction.
3. **Fail closed.** A corrupt file, an untrusted clock, or an unreachable quorum produces an error, never a guess.
4. **Boundaries are enforced, not described.** Every crate may depend only on the crates listed in a reviewed dependency policy. A check in the build pipeline fails on any new edge.

## The path of a request

```mermaid
flowchart TB
    subgraph Network
        L1[TCP listener] --> CT[Connection thread]
        L2[TLS listener] --> CT
    end
    subgraph Connection
        CT --> RESP[RESP2 / RESP3 parser]
        RESP --> SES[Session: db, protocol, MULTI queue, WATCH]
        SES --> ACL{ACL check}
    end
    subgraph Execution
        ACL --> ROUTE[Route keys to shards]
        ROUTE --> LOCK[Lock shards in canonical order]
        LOCK --> OV[Transaction overlay + clock view]
        OV --> FX[Resolved effects]
    end
    subgraph Commit
        FX --> CW{commit-wait?}
        CW -->|bounded mode| WAIT[wait until earliest > commit_ts]
        CW -->|no| P
        WAIT --> P[Journal / AOF writer: write + sync_data]
        P --> REPL[Replication feed]
        REPL --> INST[Install into shards]
    end
    INST --> REPLY[Reply in pipeline order]
```

## Sharded keyspace

```mermaid
flowchart LR
    K1["key: user:42"] -->|hash| H{owner = hash mod N}
    K2["key: order:7"] -->|hash| H
    H --> S0[(Shard 0<br/>RwLock)]
    H --> S1[(Shard 1<br/>RwLock)]
    H --> S2[(Shard …)]
    H --> SN[(Shard N-1<br/>RwLock)]
```

- The keyspace is split into `--shards` stores, 1 to 64. Each key has one owner shard, chosen by hash.
- Each shard is behind its own reader-writer lock and owns one open-addressed table in an `Arc`. Writes use `Arc::make_mut`, so snapshots stay isolated without copying the live table. Read-only commands take a shared lock, so reads of one shard run in parallel; writes take that shard's exclusive lock. Commands on different shards never wait for each other.
- A multi-key transaction locks every shard it touches in ascending shard order. A fixed order means two transactions can never hold locks the other needs, so there are no deadlocks and no global lock.
- Every connection runs on its own thread and executes commands directly against the shards. Reads never leave that thread. Durable writes make one hand-off, to the journal writer, which groups concurrent writes into one sync.

Because each entry stores absolute deadlines and concrete IDs, the shard count is not baked into the data. A journal written with 4 shards loads into 16.

### Hot-path fast path and zero-copy replies

- TCP reads parse canonical `GET` and `SET` frames directly into borrowed `FastFrame` slices in the zero-allocation request loop; other complete small bulk arrays (control commands with up to three arguments) use a borrowed 64-byte `SmallFrame` on the stack. No argument vectors are allocated. Fragmented, inline, malformed, larger, or non-canonical frames fall back to the full owned parser and preserve exact protocol errors.
- For the legacy in-memory standalone configuration with the default unrestricted user, plain `GET` and unconditional `SET` enter the direct engine path using a per-connection cached process hash seed, one 32-byte table slot per key, and in-place `SmallBytes` storage for values up to 64 bytes. It still checks ACL generation, authentication, protocol/multi state, module registration, replica/journal/feed status, clock mode, and expiry before taking the shard lock; every other state uses the full overlay/transaction path.
- Large `GET` replies (values ≥16 KiB) keep an immutable `Arc<Entry>` and emit the RESP header, stored payload, and terminator with `write_vectored` (`writev`). The payload is never copied into a reply buffer; a concurrent write replaces the entry through `Arc::make_mut`, so the in-flight reply reads the old snapshot safely.

### Collections change in place

Lists, hashes, sets, sorted sets and Streams can hold thousands of items, so a command must not pay for the items it does not touch.

```mermaid
flowchart TB
    W[Collection write on one key] --> Q{Journal, AOF, or replica attached?}
    Q -->|no| S{Shared with a snapshot<br/>or a reply in flight?}
    S -->|no| E[Edit the stored value]
    S -->|yes| C[Copy once, then edit the copy]
    Q -->|yes| O[Stage the new value in the overlay]
    O --> F[Persist and replicate its effects] --> I[Install]
```

- **Reads borrow.** `TTL`, `XLEN`, `XRANGE`, `ZRANK`, `ZRANGE` and similar commands read the stored value under the shard's shared lock and copy only what goes into the reply. `ZRANGE` by rank fully sorts only the part it returns.
- **Common writes edit.** Commands such as `LPUSH`, `HSET`, `SADD`, `ZADD`, `XADD` and `EXPIRE` check types and arguments first, then change the stored value under the exclusive lock. A command that fails, or changes nothing, leaves the value and its watchers alone.
- **Snapshots stay isolated.** The value sits behind an `Arc`. If a snapshot still holds it, `Arc::make_mut` copies it before the edit.
- **Everything else is staged.** With a journal, an AOF or a replica, the write goes through the overlay, because its effects must be recorded before they become visible. The same holds under `maxmemory`, for hashes and sets with per-item deadlines, and for the first change to a key inside `MULTI` or a script.

### Socket I/O

- **One write per batch.** Replies to a pipeline are gathered and sent together, over TCP and TLS alike. A small TLS reply is one encrypted record, not one per fragment. Replica acknowledgements and `MIGRATE` commands are also encoded in full before they are sent.
- **Receive buffers follow the traffic.** A connection starts with 2 KiB and grows to 32 KiB for pipelines. The rest of a large frame is received in one go, through a 64 KiB window. From 512 KiB, a value that ends a command is received into the memory the store will keep, so it is not copied again. Space is reserved from the size the client declares, but never past 32 times the bytes already received, so a client cannot reserve memory just by announcing a large value. Receive buffers over 260 KiB are released after use.

## Crate map

The workspace is fifteen crates. Arrows point from a crate to what it depends on.

```mermaid
flowchart BT
    kernel[rr-kernel<br/>ids, replies, clock]
    keyspace[rr-keyspace<br/>data types, deadlines] --> kernel
    rdb[rr-rdb<br/>RDB, DUMP/RESTORE] --> keyspace
    commands[rr-commands<br/>command semantics] --> kernel & keyspace & rdb
    transactions[rr-transactions<br/>effects, planning] --> kernel & commands & keyspace
    sessions[rr-sessions<br/>MULTI, WATCH, db] --> kernel & commands & transactions
    resp[rr-resp<br/>wire protocol] --> kernel & sessions
    scripting[rr-scripting<br/>Lua, Functions] --> kernel & commands
    sharding[rr-sharding<br/>owner routing] --> kernel & transactions
    persistence[rr-persistence<br/>RRJ1, AOF] --> kernel & transactions & keyspace & rdb & resp
    replication[rr-replication<br/>PSYNC, feed] --> kernel & transactions & resp
    transport[rr-transport<br/>TCP, TLS] --> resp & kernel
    engine[rr-engine<br/>execution, ACL, recovery] --> kernel & commands & keyspace & transactions & sharding & persistence & scripting & replication
    modules[rr-modules<br/>C module host] --> kernel & keyspace & commands & engine & resp
    node[rr-node<br/>binary, config, cluster, sentinel] --> engine & transport & modules & persistence & replication
```

| Crate | Owns |
|---|---|
| `rr-kernel` | Typed identifiers, owner coordinates, reply values, the bounded clock state machine, monotonic epoch time, bounded wait helpers. Depends on nothing. |
| `rr-keyspace` | Strings, lists, hashes, sets, sorted sets, Streams with consumer groups, hash-field TTLs, absolute deadlines. |
| `rr-rdb` | Redis-compatible RDB and `DUMP`/`RESTORE` encoding and decoding. |
| `rr-commands` | Command parsing and semantics over a dataset interface. |
| `rr-transactions` | Transaction planning and the effect set a transaction produces. |
| `rr-sessions` | Per-connection state: selected database, protocol version, `MULTI` queue, `WATCH`. |
| `rr-resp` | RESP2 and RESP3 framing. |
| `rr-scripting` | Embedded Lua 5.1, sandbox, Functions. |
| `rr-sharding` | Key-to-owner routing. |
| `rr-persistence` | RRJ1 journal writer and AOF effect encoding and parsing. |
| `rr-replication` | Primary feed, backlog, and replica follow. |
| `rr-transport` | TCP and TLS listeners and connection threads. |
| `rr-engine` | Execution, ACL v2, script hub, persistence and replication wiring, module integration, leases, clock gates. |
| `rr-modules` | The C module host. The only crate allowed `unsafe` code. |
| `rr-node` | The `rr-node` binary: configuration, admin commands, listeners, Cluster bus, Sentinel. |

## Transactions and effects

```mermaid
sequenceDiagram
    participant C as Client
    participant E as Engine
    participant S1 as Shard 2
    participant S2 as Shard 5
    participant J as Journal
    C->>E: MULTI / SET {a} / INCR {b} / EXEC
    E->>E: plan: shards 2 and 5
    E->>S1: lock (order: 2 first)
    E->>S2: lock (then 5)
    E->>E: apply to overlay with one clock view
    E->>J: one effect batch, sync
    E->>S1: install
    E->>S2: install
    E-->>C: [OK, 11]
```

- Commands inside `EXEC` run against an overlay, not the live shards. The overlay becomes one effect set.
- The effect set is persisted and replicated as a unit, then installed. A reader never sees half a transaction.
- `WATCH` tracks modifications and deadlines; if a watched key changed or definitely expired, `EXEC` returns null and applies nothing.

## Persistence boundary

`rr-rdb` encodes and decodes RDB and `DUMP` payloads. `rr-persistence` owns the RRJ1 journal, AOF encoding and parsing, and durability tracking. Recovery takes exactly one source: a journal, an AOF (single file, RDB preamble, or manifest), or an RDB file. Details are in [Persistence and recovery](../operate/06-persistence.md).

## Scripting and module boundaries

Scripts and module commands do not touch shards directly. They call commands against the same transaction overlay a `MULTI` block uses, so their writes become ordinary effects. That is why a Lua script or a C module write is journaled, replicated, and recovered exactly like a `SET`.

## Cluster and Sentinel

Both live in `rr-node`, beside the listeners:

- Cluster state is saved in `nodes.conf`. Slots use CRC16-XMODEM with hash tags. The cluster bus is wire-compatible and carries discovery, failure detection, slot updates, Pub/Sub, and failover votes.
- Sentinel parses and atomically rewrites its configuration, monitors over RESP, discovers peers on `__sentinel__:hello`, runs SDOWN and ODOWN with a quorum, votes in leader elections, and reconfigures replicas.

## Clock boundary

```mermaid
flowchart LR
    TT[rr-kernel clock state machine] -->|one immutable view per transaction| V[Clock view]
    V --> TTL[TTL anchoring]
    V --> EXP[Expiry decisions]
    V --> XID[Stream auto IDs]
    V --> CW[Commit-wait]
    V --> PC[Persistence cutoffs]
```

In legacy mode the view is a single instant, as on a conventional server. In bounded mode it is `[earliest, latest]` with a state, sync age, error budget, drift, commit timestamps, and fencing tokens. The full model is in [Bounded-uncertainty clock](13-bounded-time.md).

---

Previous: [C modules](../extend/11-modules.md) · Next: [Bounded-uncertainty clock](13-bounded-time.md) · [All guides](../README.md)
