# Deployment guide

> **What you will learn:** how to run Redix in production on a Linux host, in Docker, and on Kubernetes; how to pick a topology; and how to operate it day to day: health checks, backups, restarts, and the clock feed for bounded mode.

## 1. Pick a topology

```mermaid
flowchart TB
    subgraph S[Standalone]
        s1[(Redix)]
    end
    subgraph H[High availability]
        p[(Primary)] --> r1[(Replica)]
        p --> r2[(Replica)]
        q1([Sentinel]) -.monitors.-> p
        q2([Sentinel]) -.monitors.-> p
        q3([Sentinel]) -.monitors.-> p
    end
    subgraph C[Cluster]
        m1[(Master 0-5460)] --- m2[(Master 5461-10922)] --- m3[(Master 10923-16383)]
        m1 --> c1[(Replica)]
        m2 --> c2[(Replica)]
        m3 --> c3[(Replica)]
    end
```

| Topology | Survives | Scales writes | Choose it when |
|---|---|---|---|
| Standalone | Process restarts (with a journal or AOF) | No | One host, or a cache that can be rebuilt. |
| Primary, replicas, and 3 Sentinels | Loss of the primary host | No | The dataset fits one machine and you need automatic failover. |
| Cluster, 3 or more masters with replicas | Loss of any one master host | Yes, by hash slot | The dataset or write rate is larger than one machine. |

Run at least three Sentinels on separate hosts so a quorum of two survives one failure. A cluster needs a majority of masters reachable to elect a replacement.

## 2. Pre-flight checklist

- [ ] Persistence mode chosen: `journal`, `aof`, `rdb`, or memory. Only one per process.
- [ ] Data directory on local SSD or NVMe, owned by the service user, mode `0700`.
- [ ] `bind` set to a private interface, never a public address.
- [ ] `requirepass` or an ACL file configured. TLS configured if traffic leaves the host.
- [ ] Memory sized for the working set plus headroom. If using `maxmemory`, choose a policy and keep the limit below the host/container ceiling. The default `maxmemory 0` / `noeviction` never evicts.
- [ ] Client pools sized under 256 connections per listener per node.
- [ ] Long-lived connections (Pub/Sub, blocking pops) send a `PING` at least every 300 seconds.
- [ ] For bounded clock mode: a clock feed that calls `REDIX.CLOCK SYNC` more often than `redix-clock-max-sync-age-ms`.

## 3. Linux host with systemd

### Install

```sh
cargo build --release --locked
sudo install -m 0755 target/release/rr-node /usr/local/bin/rr-node

sudo useradd --system --home-dir /var/lib/redix --shell /usr/sbin/nologin redix
sudo install -d -o redix -g redix -m 0700 /var/lib/redix
sudo install -d -o root  -g redix -m 0750 /etc/redix
```

### Configuration

```conf
# /etc/redix/redix.conf
port 6380
bind 10.0.1.10
dir /var/lib/redix
journal /var/lib/redix/data.rrj
aclfile /etc/redix/users.acl
```

```conf
# /etc/redix/users.acl  (mode 0640, owner root:redix)
user default off
user app on >replace-with-a-long-secret ~app:* &app:* +@all -@admin -@dangerous
user ops on >replace-with-another-secret ~* &* +@all
```

### Unit file

```ini
# /etc/systemd/system/redix.service
[Unit]
Description=Redix Redis-compatible server
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=redix
Group=redix
ExecStart=/usr/local/bin/rr-node /etc/redix/redix.conf
Restart=on-failure
RestartSec=2s

# One OS thread per client connection.
TasksMax=4096
LimitNOFILE=65536

# Hardening
NoNewPrivileges=yes
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes
ReadWritePaths=/var/lib/redix
ReadOnlyPaths=/etc/redix

[Install]
WantedBy=multi-user.target
```

If you use `ACL SAVE`, the ACL file must be writable: move it under `/var/lib/redix` or add its directory to `ReadWritePaths`. Sentinel rewrites its own configuration file, so the same applies to `sentinel.conf`.

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now redix
journalctl -u redix -f        # wait for: ready 10.0.1.10:6380 shards=… journal=true
```

## 4. Docker

The repository's `Dockerfile` builds a two-stage image:

| Property | Value |
|---|---|
| Base | `debian:bookworm-slim` |
| User | `redix`, UID and GID `10001` |
| Data volume | `/data` |
| Exposed ports | `6380` (clients), `16379` (cluster bus) |
| Default command | `--port 6380 --bind 0.0.0.0 --dir /data --shards 4 --journal /data/data.rrj` |
| Included tools | `redis-cli`, for health checks |

```sh
docker build -t redix:1.0.1 .

docker run -d --name redix \
  -p 127.0.0.1:6380:6380 \
  -v redix-data:/data \
  --restart unless-stopped \
  redix:1.0.1
```

Arguments after the image name replace the default command, so repeat the flags you still need:

```sh
docker run -d --name redix \
  -p 127.0.0.1:6380:6380 \
  -v redix-data:/data \
  -v "$PWD/users.acl:/etc/redix/users.acl:ro" \
  redix:1.0.1 \
  --port 6380 --bind 0.0.0.0 --dir /data --shards 8 \
  --journal /data/data.rrj --aclfile /etc/redix/users.acl
```

> [!IMPORTANT]
> Publish the port on `127.0.0.1` or a private interface. `-p 6380:6380` exposes the server on every host interface.

## 5. Docker Compose: primary, replica, and Sentinels

The repository's `docker-compose.yml` runs one standalone node. This stack adds a replica and three Sentinels:

Sentinel addresses must be IP addresses, so the stack pins them on a private network.

```yaml
# compose.ha.yml
networks:
  redix:
    ipam:
      config: [{ subnet: 172.28.0.0/24 }]

x-health: &health
  test: ["CMD", "redis-cli", "-p", "6380", "PING"]
  interval: 2s
  retries: 15

services:
  primary:
    image: redix:1.0.1
    command: ["--port", "6380", "--bind", "0.0.0.0", "--dir", "/data", "--journal", "/data/data.rrj"]
    volumes: ["primary-data:/data"]
    networks: { redix: { ipv4_address: 172.28.0.10 } }
    healthcheck: *health

  replica:
    image: redix:1.0.1
    # A replica loads its data from the primary, so no --journal here.
    command: ["--port", "6380", "--bind", "0.0.0.0", "--dir", "/data", "--replicaof", "172.28.0.10", "6380"]
    networks: { redix: { ipv4_address: 172.28.0.11 } }
    healthcheck: *health
    depends_on: { primary: { condition: service_healthy } }

  sentinel-1: &sentinel
    image: redix:1.0.1
    entrypoint: ["/bin/sh", "-c"]
    command:
      - |
        [ -f /data/sentinel.conf ] || printf '%s\n' \
          'port 26379' 'bind 0.0.0.0' \
          'sentinel monitor main 172.28.0.10 6380 2' \
          'sentinel down-after-milliseconds main 5000' \
          'sentinel failover-timeout main 60000' > /data/sentinel.conf
        exec /usr/local/bin/rr-node --sentinel /data/sentinel.conf
    volumes: ["sentinel-1:/data"]
    networks: [redix]
    depends_on: { replica: { condition: service_healthy } }
  sentinel-2:
    <<: *sentinel
    volumes: ["sentinel-2:/data"]
  sentinel-3:
    <<: *sentinel
    volumes: ["sentinel-3:/data"]

volumes:
  primary-data:
  sentinel-1:
  sentinel-2:
  sentinel-3:
```

The configuration is written only on first start, because Sentinel rewrites it with what it learns and a restart should keep that state.

```sh
docker compose -f compose.ha.yml up -d
docker compose -f compose.ha.yml exec sentinel-1 \
  redis-cli -p 26379 SENTINEL GET-MASTER-ADDR-BY-NAME main
```

## 6. Kubernetes

A StatefulSet gives each pod a stable name and its own volume. This manifest runs a single journaled node. For HA, run a second StatefulSet of replicas with `--replicaof` and a Sentinel Deployment, following the Compose layout above.

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: redix-acl
stringData:
  users.acl: |
    user default off
    user app on >replace-with-a-long-secret ~* &* +@all -@admin -@dangerous
---
apiVersion: v1
kind: Service
metadata:
  name: redix
spec:
  clusterIP: None
  selector: { app: redix }
  ports:
    - { name: resp, port: 6380 }
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: redix
spec:
  serviceName: redix
  replicas: 1
  selector:
    matchLabels: { app: redix }
  template:
    metadata:
      labels: { app: redix }
    spec:
      securityContext:
        runAsUser: 10001
        runAsGroup: 10001
        fsGroup: 10001
      containers:
        - name: redix
          image: redix:1.0.1
          args:
            - --port
            - "6380"
            - --bind
            - 0.0.0.0
            - --dir
            - /data
            - --shards
            - "4"
            - --journal
            - /data/data.rrj
            - --aclfile
            - /etc/redix/users.acl
          ports:
            - { name: resp, containerPort: 6380 }
          resources:
            requests: { cpu: "4", memory: 8Gi }
            limits: { memory: 8Gi }
          readinessProbe:
            exec: { command: ["sh", "-c", "redis-cli -p 6380 PING | grep -qE 'PONG|NOAUTH'"] }
            periodSeconds: 5
          livenessProbe:
            tcpSocket: { port: 6380 }
            initialDelaySeconds: 10
            periodSeconds: 10
          volumeMounts:
            - { name: data, mountPath: /data }
            - { name: acl, mountPath: /etc/redix, readOnly: true }
      volumes:
        - name: acl
          secret: { secretName: redix-acl }
  volumeClaimTemplates:
    - metadata: { name: data }
      spec:
        accessModes: ["ReadWriteOnce"]
        resources: { requests: { storage: 20Gi } }
```

- Without `--shards`, Redix uses the CPU count it can see, capped at 64. Set it to match the CPU request.
- Set the container memory limit with headroom above the process and dataset. The default `maxmemory 0` does not evict, so a node that hits the cgroup limit is killed; if enabling `maxmemory`, keep its dataset limit below the cgroup ceiling.
- Sentinel monitors primaries by IP address, not DNS name. Point it at pod IPs and let it follow failovers from there.
- In cluster mode, set `--cluster-announce-ip` to the pod IP (from the downward API) so other nodes and clients reach the pod, not the container's view of itself.

## 7. TLS in production

```sh
# Private CA
openssl req -x509 -new -nodes -newkey rsa:4096 -days 3650 \
  -keyout ca.key -out ca.crt -subj "/CN=redix-ca"

# Server certificate
openssl req -new -nodes -newkey rsa:2048 \
  -keyout server.key -out server.csr -subj "/CN=redix.internal"
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -days 825 -out server.crt \
  -extfile <(printf "subjectAltName=DNS:redix.internal,IP:10.0.1.10")
```

```sh
rr-node /etc/redix/redix.conf \
  --tls-port 6381 \
  --tls-cert-file /etc/redix/tls/server.crt \
  --tls-key-file /etc/redix/tls/server.key \
  --tls-ca-cert-file /etc/redix/tls/ca.crt \
  --tls-auth-clients yes

redis-cli --tls -p 6381 --cacert ca.crt --cert client.crt --key client.key PING
```

The TLS listener runs beside the plain port. To accept TLS only, bind the plain port to `127.0.0.1` and let only local health checks use it. Certificates are read at startup, so rotating them means a restart; with replicas and Sentinel, that is a rolling restart with no downtime.

## 8. Feeding the bounded clock

In `bounded` mode, Redix does not read GPS or PTP hardware itself. You give it an interval that contains true time, and it keeps every promise that interval allows. Anything that can bound its own error can be the source: PTP, chrony, a GPS receiver, or a cloud provider's time service.

```mermaid
sequenceDiagram
    participant T as Time source (chrony / PTP / GPS)
    participant F as Clock feed
    participant R as Redix
    loop every 1 s, well inside max-sync-age
        F->>T: read offset and error bound
        F->>F: earliest = now - bound - margin<br/>latest = now + bound + margin
        F->>R: REDIX.CLOCK SYNC earliest latest
        R-->>F: OK (state synchronized)
    end
    Note over R: No sync within max-sync-age:<br/>state becomes unsynchronized,<br/>time-ordered commands fail closed
```

An example feed using chrony. It is a starting point, not a turnkey tool: check the bound it computes against your hardware.

```sh
#!/bin/sh
# redix-clock-feed.sh: push chrony's error bound into Redix once a second.
set -eu
PORT=${PORT:-6380}
MARGIN_NS=${MARGIN_NS:-200000}   # 200 us for command transit and scheduling

while :; do
  # Root delay / 2 + root dispersion is chrony's bound on the clock error (seconds).
  bound_ns=$(chronyc -c tracking | awk -F, '{ printf "%d", ($11 / 2 + $12) * 1e9 }')
  now_ns=$(date +%s%N)
  err=$((bound_ns + MARGIN_NS))
  redis-cli -p "$PORT" REDIX.CLOCK SYNC $((now_ns - err)) $((now_ns + err)) >/dev/null
  sleep 1
done
```

Size the contract to what the source can really deliver. If chrony usually reports 1 to 3 ms of error, the defaults (1 ms half-width) are too tight and every sync will be rejected. A contract for that host:

```conf
redix-clock-mode bounded
redix-clock-base-error-us 4000
redix-clock-drift-ppm 15
redix-clock-max-sync-age-ms 10000
redix-clock-max-clock-error-us 5000
redix-clock-interval-width-us 10000
redix-commit-wait yes
redix-commit-wait-max-ms 20
```

`4000 + 15 × 10000 / 1000 = 4150 ≤ 5000`, `10000 ≥ 2 × 5000`, `20 × 1000 ≥ 10000`. Watch the result with `REDIX.CLOCK STATUS`.

## 9. Day-two operations

### Health checks

| Check | Command | Healthy result |
|---|---|---|
| Liveness | TCP connect to the client port | Connection accepted |
| Readiness | `redis-cli -p 6380 PING` | `PONG` (or `NOAUTH` when a password is required) |
| Role | `redis-cli -p 6380 ROLE` | `master`, or `slave` with link `connected` |
| Replication | `INFO replication` | `master_link_status:up` on replicas |
| Cluster | `CLUSTER INFO` | `cluster_state:ok` |
| Clock | `REDIX.CLOCK STATUS` | `state` is `synchronized` or `free_running` |
| Security | `ACL LOG 10` | No unexpected denials |

Track process memory from the host or container runtime (RSS, cgroup memory) alongside `INFO memory`. `used_memory` is dataset accounting shared with `MEMORY USAGE`; it excludes process overhead and drives `maxmemory` enforcement, which defaults to unlimited (`maxmemory 0`).

### Backups

| Mode | How to back up | How to check the copy |
|---|---|---|
| RDB | `BGSAVE`, then copy the RDB file when `LASTSAVE` advances. | `redis-check-rdb` accepts Redix snapshots. |
| AOF | Copy the manifest and every file it lists, or snapshot the volume. | `redis-check-aof`. |
| Journal | Snapshot the volume (LVM, ZFS, EBS, persistent-disk snapshot). | Start a throwaway node on the copy with `--port 0`. It validates every record and refuses a corrupt journal instead of serving partial data. |

### Restarts and upgrades

- Redix syncs every journal or AOF write before replying, so a stop or crash loses no acknowledged write in those modes. In memory or RDB mode, run `SAVE` first if you need the data.
- `--shards` can change between restarts. Data and TTLs carry over.
- For zero downtime with Sentinel: upgrade replicas one at a time, wait for `master_link_status:up`, then run `SENTINEL FAILOVER <name>` and upgrade the old primary last.
- For a cluster: upgrade replicas first, then use `CLUSTER FAILOVER` on each replica to move mastership before upgrading the old master.

### Troubleshooting

| Message | Meaning | Action |
|---|---|---|
| `choose one recovery source` | More than one of `journal`, `aof`, `rdb` is set. `dbfilename` in the file counts as `rdb`. | Keep one. |
| `replica cannot use local recovery files` | A replica was started with a data file. | Remove the file flags from replicas. |
| `-ERR max number of clients reached` | 256 connections on one listener. | Shrink client pools or add nodes. |
| `CLOCK_UNTRUSTED clock state is unsynchronized` | The clock feed stopped or its bounds exceed the contract. | Check the feed and `REDIX.CLOCK STATUS`. |
| `CLOCK_TIMEOUT` | Commit-wait could not finish within `redix-commit-wait-max-ms`. | Tighten the time source or raise the budget. |
| `--tls-port requires --tls-cert-file` | TLS port without a certificate. | Add the certificate and key. |

---

Previous: [Command reference notes](../start/04-commands.md) · Next: [Persistence and recovery](06-persistence.md) · [All guides](../README.md)
