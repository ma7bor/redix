# Configuration reference

> **What you will learn:** how Redix reads its settings, every key it understands, and which ones you can change at runtime.

## How settings are resolved

Redix reads `name value` settings from three places:

```mermaid
flowchart LR
    D[Built-in defaults] --> F[Configuration file]
    F --> C[Command-line flags]
    C --> R[(Effective configuration)]
    R --> G[CONFIG GET / INFO]
```

Later sources win. A flag always overrides the same key in the file.

```sh
# file only
rr-node /etc/redix/redix.conf

# file plus overrides
rr-node /etc/redix/redix.conf --port 7000 --shards 8

# flags only
rr-node --port 6380 --journal /var/lib/redix/data.rrj
```

### File syntax

```conf
# Comments start with '#'. Keys are case-insensitive.
port 6380
bind "10.0.1.15 127.0.0.1"
dir /var/lib/redix

# Values may be quoted. Inline comments after a value are ignored.
requirepass "s3cret value"   # quoted to keep the space

# Split large setups into files. Relative paths resolve from this file.
include /etc/redix/tls.conf
```

- `include` nests up to 8 levels deep.
- `slaveof` is read as `replicaof`.
- Flags take the form `--name value` or `--name=value`.

### Value types

| Type | Accepted values |
|---|---|
| Boolean | `yes` `no` `on` `off` `true` `false` `1` `0` `enabled` (anything else reads as false) |
| Path | Absolute, or relative to the working directory. `dbfilename` and `cluster-config-file` resolve against `dir`. |
| Duration | Plain integers. The unit is in the key name: `-ms`, `-us`. |

## Server

| Key | Default | Description |
|---|---|---|
| `port` | `6380` | Plain-text RESP listener port. `0` picks a free port and prints it on the `ready` line. |
| `bind` | `127.0.0.1` | Space-separated address list. Redix binds the first address in the list that succeeds. IPv6 addresses are accepted. A leading `-` is accepted and ignored. |
| `shards` | CPU count, at most 64 | Number of keyspace shards, from 1 to 64. Each shard has its own lock. Can change between restarts without losing data. |
| `dir` | `.` | Working directory for snapshot, AOF, and cluster files. |
| `redis-compat-version` | `7.4.7` | Redis compatibility profile selected at startup: `7.4.7`, `8.12.0`, `8.12.1`, or `8.12.2`. Controls command metadata, `INFO redis_version`, and availability of 8.12-only commands; it is independent of RESP2/RESP3. Invalid values stop startup. |
| `lua-time-limit` | `5000` | Maximum Lua execution time in milliseconds before a running script is aborted; `0` disables the limit. Also adjustable at runtime with `CONFIG SET lua-time-limit`. |

## Persistence

| Key | Default | Description |
|---|---|---|
| `journal` | unset | Native RRJ1 journal path. Writes are synced before the reply. |
| `aof` | unset | AOF file, manifest, or directory to load and append to. |
| `rdb` | unset | RDB snapshot to load at startup and to write on `SAVE` and `BGSAVE`. |
| `appendonly` | `no` | When `yes` and `aof` is unset, look for a `.manifest` in `dir/appenddirname`, falling back to `dir/appendfilename`. |
| `appendfilename` | `appendonly.aof` | Single-file AOF name used by `appendonly yes`. |
| `appenddirname` | `appendonlydir` | Directory searched for an AOF manifest. |
| `dbfilename` | `dump.rdb` | When present in the configuration and `rdb` is unset, sets the RDB path to `dir/dbfilename`. |

Use one of `journal`, `aof`, or `rdb` per process. See [Persistence and recovery](../operate/06-persistence.md).

## Security

| Key | Default | Runtime | Description |
|---|---|---|---|
| `requirepass` | unset | `CONFIG SET` | Password for the `default` user. |
| `aclfile` | unset | `CONFIG SET` | ACL v2 file loaded at startup and used by `ACL LOAD` and `ACL SAVE`. |
| `tls-port` | unset | no | Adds a TLS listener on this port. `0` disables it. |
| `tls-cert-file` | unset | no | PEM certificate chain. Required with `tls-port`. |
| `tls-key-file` | unset | no | PEM private key. Required with `tls-port`. |
| `tls-ca-cert-file` | unset | no | PEM CA bundle used to check client certificates. |
| `tls-auth-clients` | `no` | no | `yes` requires every TLS client to present a certificate signed by the CA. |

See [ACL v2 and TLS](../operate/09-security.md).

## Replication

| Key | Default | Description |
|---|---|---|
| `replicaof` | unset | `<host> <port>` of the primary. Starts the process as a replica. |
| `slaveof` | unset | Alias for `replicaof`. |

A replica loads its dataset from the primary, so it cannot be combined with `journal`, `aof`, or `rdb`. At runtime, use `REPLICAOF host port` and `REPLICAOF NO ONE`. See [Replication](../operate/07-replication.md).

## Cluster

| Key | Default | Description |
|---|---|---|
| `cluster-enabled` | `no` | Run as a cluster node. |
| `cluster-config-file` | `nodes.conf` | Node state file, resolved against `dir`. Rewritten atomically. |
| `cluster-node-timeout` | `15000` | Milliseconds of silence before a node is suspected failed. |
| `cluster-port` | client port + 10000 | Cluster bus port. |
| `cluster-announce-ip` | bind address | IP that other nodes and clients should use. Set it behind NAT or in containers. |
| `cluster-announce-port` | client port | Client port to announce. |
| `cluster-announce-bus-port` | bus port | Bus port to announce. |
| `cluster-announce-hostname` | unset | Hostname to announce. |
| `cluster-require-full-coverage` | `yes` | Refuse queries when any slot is unassigned. |
| `cluster-allow-reads-when-down` | `no` | Serve reads while the cluster state is `fail`. |
| `cluster-replica-no-failover` | `no` | Stop this replica from starting an automatic failover. |

See [Cluster and Sentinel](../operate/08-cluster-sentinel.md).

## Sentinel

Start Sentinel with `--sentinel <file>`. The file uses the standard Sentinel directives:

```conf
port 26379
bind 0.0.0.0
sentinel monitor orders 10.0.1.10 6380 2
sentinel down-after-milliseconds orders 5000
sentinel failover-timeout orders 60000
sentinel parallel-syncs orders 1
sentinel auth-user orders sentinel
sentinel auth-pass orders change-me
sentinel notification-script orders /usr/local/bin/notify.sh
sentinel client-reconfig-script orders /usr/local/bin/reconfig.sh
```

Sentinel rewrites this file atomically as it learns epochs, replicas, and peer Sentinels. The file must be writable by the Sentinel process.

## Bounded-uncertainty clock

These keys are read once at startup. `CONFIG SET` refuses them with `ERR clock configuration is immutable at runtime`, so a running node's time guarantees cannot change under live traffic.

| Key | Default | Description |
|---|---|---|
| `redix-clock-mode` | `legacy` | `legacy` uses a single wall-clock reading. `bounded` uses `[earliest, latest]` intervals. `--truetime yes` is a shortcut for `bounded`. |
| `redix-clock-source` | `manual` | Bounds are supplied with `REDIX.CLOCK SYNC`. |
| `redix-clock-trusted-states` | `synchronized,free_running` | Clock states allowed to make time-ordered claims. |
| `redix-clock-base-error-us` | `500` | Error of the time source itself, in microseconds. |
| `redix-clock-drift-ppm` | `15` | Worst-case oscillator drift, in parts per million. |
| `redix-clock-max-sync-age-ms` | `30000` | How long a sync stays fresh. Sync more often than this. |
| `redix-clock-max-clock-error-us` | `1000` | Largest allowed half-width of the interval. |
| `redix-clock-interval-width-us` | `2000` | Largest allowed interval width. |
| `redix-clock-leap-handling` | `slew` | `slew`, `smear`, `tai`, or `reject`. |
| `redix-clock-trace-file` | unset | Append JSONL clock events to this path. |
| `redix-commit-wait` | `no` | Make every write wait out the clock uncertainty before it becomes visible. |
| `redix-commit-wait-timestamp` | `latest` | Only `latest` is accepted. |
| `redix-commit-wait-max-ms` | `4` | Longest a commit may wait, in milliseconds. |

Startup rejects a contract that cannot hold:

```text
trusted states    ⊆ {synchronized, free_running}
base_error_us + drift_ppm × max_sync_age_ms / 1000  ≤  max_clock_error_us
interval_width_us                                   ≥  2 × max_clock_error_us
commit_wait_max_ms × 1000                           ≥  interval_width_us
```

With the defaults: `500 + 15 × 30000 / 1000 = 950 ≤ 1000`, `2000 ≥ 2 × 1000`, and `4 × 1000 ≥ 2000`. The meaning of each bound is in [Bounded-uncertainty clock](../deep-dives/13-bounded-time.md).

## Memory and eviction

`maxmemory` defaults to `0` (unlimited) and `maxmemory-policy` defaults to `noeviction`. Both are runtime-configurable with `CONFIG SET` and reported by `CONFIG GET` and `INFO memory`. `maxmemory` accepts plain bytes or Redis memory units (`k`, `kb`, `m`, `mb`, `g`, `gb`), and the policies are `noeviction`, `allkeys-lru`, `allkeys-lfu`, `allkeys-random`, `volatile-lru`, `volatile-lfu`, `volatile-random`, and `volatile-ttl`.

`INFO memory` reports the dataset footprint with the same accounting as `MEMORY USAGE`; it is not process RSS. When a limit is exceeded, the eviction policy selects keys before the command runs, reclaiming expired keys first and restricting `volatile-*` policies to keys with a key-level TTL. Evictions commit atomically with the triggering command, including inside `MULTI`/`EXEC` and Lua scripts, and are journaled, written to AOF, and replicated. With `noeviction`, commands that may grow the dataset receive `OOM command not allowed when used memory > 'maxmemory'.`, while reclaiming commands such as `DEL` still run; queueing such a command inside `MULTI` fails before `EXEC` and aborts the transaction.

## Fixed limits

These values are built in and reported by `CONFIG GET` and `INFO`. Plan capacity around them.

| Limit | Value | Effect |
|---|---|---|
| `maxclients` | 256 per listener | Connection 257 receives `-ERR max number of clients reached`. The plain and TLS listeners count separately. |
| Idle timeout | 300 s | A connection that sends nothing for 300 seconds is closed. Long-lived subscribers should `PING` periodically. |
| Write timeout | 30 s | A client that stops reading its replies for 30 seconds is disconnected. |
| Input buffer | 64 MiB per connection | A pipeline that buffers more than this is closed. |
| `databases` | 16 | `SELECT 0` to `SELECT 15`. Cluster mode allows only database 0. |

## Runtime inspection

```sh
redis-cli -p 6380 CONFIG GET '*'
redis-cli -p 6380 CONFIG GET 'redix-clock-*'
redis-cli -p 6380 CONFIG SET requirepass new-secret
redis-cli -p 6380 INFO replication
```

---

Previous: [Getting started](01-getting-started.md) · Next: [Capabilities](03-capabilities.md) · [All guides](../README.md)
