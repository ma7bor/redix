# Replication

> **What you will learn:** how to add replicas, what travels on the replication link, how to confirm a write reached replicas, and how Redix and Redis replicate with each other.

## Start a replica

```sh
rr-node --port 6381 --replicaof 10.0.1.10 6380
```

Or at runtime:

```sh
redis-cli -p 6381 REPLICAOF 10.0.1.10 6380
redis-cli -p 6381 ROLE
```

A replica receives its whole dataset from the primary, so it does not take `--journal`, `--aof`, or `--rdb`. Replicas reject writes:

```text
READONLY You can't write against a read only replica.
```

## The handshake

```mermaid
sequenceDiagram
    participant R as Replica
    participant P as Primary
    R->>P: REPLCONF listening-port 6381
    R->>P: PSYNC <replid> <offset>  (or ? -1)
    alt history matches and offset is in the backlog
        P-->>R: +CONTINUE <replid>
        P-->>R: missed bytes from the backlog
    else first sync or history diverged
        P-->>R: +FULLRESYNC <replid> <offset>
        P-->>R: RDB snapshot + Functions + metadata
    end
    loop live
        P-->>R: MULTI ... EXEC effect batches
        R->>P: REPLCONF ACK <offset>
    end
```

- A Redix replica opens the link with `PSYNC ? -1` and takes a full sync. A Redix primary also serves partial resync: a replica that presents a known history and an offset still in the backlog, such as a reconnecting Redis replica, gets `+CONTINUE` and only the bytes it missed.
- A full sync sends an RDB-compatible image with absolute deadlines, concrete Stream IDs, Function libraries, and auxiliary metadata.
- Live traffic is a stream of `MULTI`/`EXEC` batches holding resolved effects. A replica never re-runs a script, never generates a Stream ID, and never recomputes a TTL from its own clock. Primary and replica cannot drift apart because their clocks disagree.
- Replicas acknowledge their offset with `REPLCONF ACK`. The primary asks for fresh acknowledgements with `REPLCONF GETACK *` when a client calls `WAIT`.

## Confirming durability across nodes

```sh
redis-cli -p 6380 SET invoice:981 paid
redis-cli -p 6380 WAIT 1 500        # returns the number of replicas that have it
redis-cli -p 6380 WAITAOF 1 1 500   # local fsync count, replica fsync count
```

| Command | Returns | Use it when |
|---|---|---|
| `WAIT numreplicas timeout` | Number of replicas whose `REPLCONF ACK` offset covers the write. | A write must exist on another host before you continue. |
| `WAITAOF numlocal numreplicas timeout` | `[local_fsynced, replica_aof_acked]`: whether the local AOF prefix is durable (0 or 1) and how many replicas sent `FACK` for the write offset. | You need both the local AOF and replica AOF copies on disk. |

`WAIT` and `WAITAOF` block up to their timeout and return the current counts on timeout; timeout `0` waits indefinitely. `numlocal` must be `0` or `1`; `WAITAOF` is rejected on a replica and when `numlocal` is `1` without local AOF enabled.

## Runtime administration

```sh
REPLICAOF 10.0.1.10 6380    # follow a primary
REPLICAOF NO ONE            # promote to primary
ROLE                        # master or slave, offsets, link state
INFO replication
```

`INFO replication` reports:

| Field | Meaning |
|---|---|
| `role` | `master` or `slave` |
| `connected_slaves` | Number of attached replicas |
| `slaveN` | `ip=…,port=…,state=online,offset=…` for each replica |
| `master_host`, `master_port` | Upstream, on a replica |
| `master_link_status` | `up` once the replica is streaming |
| `master_replid`, offsets | Replication history and position |
| `slave_priority` | Used by Sentinel to pick a promotion candidate |

Switching a node to a new upstream starts from a fresh in-memory dataset that is filled by the new primary.

## Mixed Redis and Redix

Replication is wire-compatible in both directions. These combinations are tested with Redis 7.4.7:

```mermaid
flowchart LR
    A[(Redix primary)] --> B[(Redis 7.4.7 replica)]
    C[(Redis 7.4.7 primary)] --> D[(Redix replica)]
```

- A Redis 7.4.7 replica following a Redix primary and applying live updates.
- A Redix replica following a Redis 7.4.7 primary, including `WAIT` acknowledgements, forced reconnects, and continued updates.
- Read-only enforcement, deletes, multi-key updates, and snapshot recovery.

That makes it practical to put Redix replicas next to an existing Redis primary, compare behavior under real traffic, and move over when you are ready.

## With the bounded clock

- A replica applies replicated deadlines and IDs even when its own clock is untrusted, because they arrive already resolved.
- Reads of keys with deadlines on that replica wait until its clock is trusted, so the replica never claims a key is alive or expired on a clock it cannot vouch for.
- A primary with `redix-commit-wait yes` publishes a write to replicas only after the commit-wait finishes. No replica can show a write that the primary has not yet made visible.

---

Previous: [Persistence and recovery](06-persistence.md) · Next: [Cluster and Sentinel](08-cluster-sentinel.md) · [All guides](../README.md)
