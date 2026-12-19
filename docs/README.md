# Redix documentation

Read these guides in order, or jump to what you need. Each part goes one layer deeper than the one before it: first you run Redix, then you put it in production, then you extend it, and finally you see how it is built and tested.

```mermaid
flowchart LR
    S[1. Start] --> O[2. Operate] --> E[3. Extend] --> D[4. Deep dives]
```

## 1. Start

Run Redix, configure it, and see what it supports.

| # | Guide | You will learn |
|---|---|---|
| 1 | [Getting started](start/01-getting-started.md) | Build, run, connect a client, choose persistence. |
| 2 | [Configuration reference](start/02-configuration.md) | Every key, its default, and the built-in limits. |
| 3 | [Capabilities](start/03-capabilities.md) | The feature matrix, how each feature is tested, and what only Redix does. |
| 4 | [Command reference notes](start/04-commands.md) | Command families, Redix extensions, error replies. |

## 2. Operate

Put it in production and keep it there.

| # | Guide | You will learn |
|---|---|---|
| 5 | [Deployment guide](operate/05-deployment.md) | systemd, Docker, Compose, Kubernetes, TLS, the clock feed, backups, upgrades. |
| 6 | [Persistence and recovery](operate/06-persistence.md) | RRJ1, AOF, and RDB; when a write is durable; migrating from Redis. |
| 7 | [Replication](operate/07-replication.md) | Replicas, `WAIT`, and replication with Redis in both directions. |
| 8 | [Cluster and Sentinel](operate/08-cluster-sentinel.md) | Slots, routing, failover, and Sentinel. |
| 9 | [ACL v2 and TLS](operate/09-security.md) | Least-privilege users, auditing, encryption. |

## 3. Extend

Run your own logic inside the server.

| # | Guide | You will learn |
|---|---|---|
| 10 | [Scripting and Functions](extend/10-scripting.md) | Lua, Functions, and why scripts replay deterministically. |
| 11 | [C modules](extend/11-modules.md) | Loading native extensions. |

## 4. Deep dives

How Redix works inside, and how its claims are tested.

| # | Guide | You will learn |
|---|---|---|
| 12 | [Architecture overview](deep-dives/12-architecture.md) | The request path, sharded locking, the crate map, transactions. |
| 13 | [Bounded-uncertainty clock](deep-dives/13-bounded-time.md) | TrueTime-style intervals, commit-wait, fencing leases. |
| 14 | [Benchmarks](deep-dives/14-benchmarks.md) | Throughput results, saved run data, measurement method, and the test suites. |

For why the project exists, read the [Author's note](../AUTHOR-NOTE.md).
