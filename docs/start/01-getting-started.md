# Getting started

> **What you will do:** build Redix, start a server, talk to it with any Redis client, and pick a persistence mode. About ten minutes.

Redix ships as one binary, `rr-node`. The same binary runs a standalone server, a replica, a cluster node, or a Sentinel. It speaks RESP2 and RESP3, so `redis-cli` and every mainstream Redis client library work unchanged.

```mermaid
flowchart LR
    A[cargo build] --> B[rr-node]
    B --> C{mode}
    C -->|default| D[Standalone server]
    C -->|--replicaof| E[Replica]
    C -->|--cluster-enabled yes| F[Cluster node]
    C -->|--sentinel| G[Sentinel]
```

## 1. Requirements

| Requirement | Version | Why |
|---|---|---|
| Rust toolchain | 1.88 or newer (the Docker image uses 1.90) | The workspace uses the 2024 edition. |
| C compiler | Any `cc` | Builds the Lua runtime and the module shim. |
| `redis-cli` | Any recent version | Optional, for talking to the server. |
| Docker | 20.10 or newer | Optional, for container builds. |

## 2. Build

```sh
git clone https://github.com/DrHazemAli/redix.git
cd redix
cargo build --release --locked
```

The binary lands at `target/release/rr-node`. For a debug build, drop `--release`.

## 3. Start a server

```sh
mkdir -p -m 700 var
target/release/rr-node --port 6380 --shards 4 --journal var/data.rrj
```

When the listener is up, Redix prints one line:

```text
ready 127.0.0.1:6380 shards=4 journal=true
```

Process supervisors and scripts can wait for that line before sending traffic.

To expose a specific Redis compatibility profile instead of the default `7.4.7`, add `--redis-compat-version 8.12.2` (or set `redis-compat-version 8.12.2` in the configuration file). The profile is fixed at startup and changes command metadata, `INFO redis_version`, and whether 8.12-only commands are accepted; it does not change the RESP protocol version.

> [!NOTE]
> Redix listens on `127.0.0.1:6380` by default. The port differs from Redis (`6379`) on purpose, so both can run side by side while you compare them.

## 4. Talk to it

```sh
redis-cli -p 6380 PING
redis-cli -p 6380 SET user:42 '{"name":"Ada"}' EX 3600
redis-cli -p 6380 GET user:42
redis-cli -p 6380 TTL user:42
redis-cli -p 6380 XADD events '*' type signup user 42
```

From application code, point your existing client at port 6380:

```python
import redis

r = redis.Redis(host="127.0.0.1", port=6380, protocol=3)
r.set("greeting", "hello from Redix")
print(r.get("greeting"))
```

```javascript
import { createClient } from "redis";

const client = createClient({ url: "redis://127.0.0.1:6380" });
await client.connect();
await client.set("greeting", "hello from Redix");
console.log(await client.get("greeting"));
```

## 5. Choose how data survives a restart

Each process uses one recovery source. Pick it at startup.

| Mode | Flag | What happens on write | Use it when |
|---|---|---|---|
| Memory | none | Nothing is written to disk. | Caches and tests. |
| Native journal | `--journal path` | The effect is checksummed, written, and `sync_data`'d before the client gets a reply. | You want the strongest durability Redix offers. |
| AOF | `--aof path` | The effect is appended in the standard AOF format and synced before the reply. | You want files Redis 7.4.7 can also load. |
| RDB | `--rdb path` | Nothing per write; `SAVE` and `BGSAVE` write snapshots. | Periodic snapshots are enough. |

```mermaid
flowchart TD
    Q1{Must every acknowledged write survive a crash?}
    Q1 -->|No| Q2{Need snapshots for backup?}
    Q2 -->|No| M[Memory]
    Q2 -->|Yes| R[RDB]
    Q1 -->|Yes| Q3{Must Redis also read the files?}
    Q3 -->|Yes| A[AOF]
    Q3 -->|No| J[Native journal]
```

The details, including recovery rules and file formats, are in [Persistence and recovery](../operate/06-persistence.md).

## 6. Use a configuration file

Every option works as a flag (`--name value`) or as a `name value` line in a configuration file. Flags override the file.

```conf
# redix.conf
port 6380
bind 127.0.0.1
dir /var/lib/redix
journal /var/lib/redix/data.rrj
requirepass change-me
```

```sh
target/release/rr-node ./redix.conf --shards 8
```

All keys and defaults are in the [Configuration reference](02-configuration.md).

## 7. Run it in a container

```sh
docker compose up -d --build
docker compose ps
redis-cli -p 6380 PING
```

The Compose stack builds the image, stores data in the `redix-data` volume, runs as a non-root user, and health-checks the server with `PING`. Production container, systemd, and Kubernetes setups are in the [Deployment guide](../operate/05-deployment.md).

## 8. Try the features that set Redix apart

Turn on the bounded-uncertainty clock and see time as an interval rather than a point:

```sh
target/release/rr-node --port 6390 --redix-clock-mode bounded
```

```sh
now=$(date +%s%N)
redis-cli -p 6390 REDIX.CLOCK SYNC $((now - 400000)) $((now + 400000))
redis-cli -p 6390 REDIX.CLOCK NOW
```

The reply includes `earliest_ns`, `latest_ns`, and the clock `state`. Expiry, Stream IDs, and commit visibility now follow those bounds. The model is explained in [Bounded-uncertainty clock](../deep-dives/13-bounded-time.md).

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `Address already in use` | Another process holds the port. | Pick another `--port`, or stop the other process. |
| `expected 1..64 shards` | `--shards` is out of range. | Use a value from 1 to 64. |
| `replica cannot use local recovery files` | `--replicaof` combined with `--journal`, `--aof`, or `--rdb`. | A replica loads its data from the primary. Remove the file flags. |
| `journal record validation` error at startup | The journal is truncated or corrupt. | Redix refuses to serve partial data. Restore the file from backup. |
| `CLOCK_UNTRUSTED` replies | Bounded clock mode without a recent `REDIX.CLOCK SYNC`. | Feed the clock bounds, or start in the default legacy mode. |

---

Next: [Configuration reference](02-configuration.md) · [All guides](../README.md)
