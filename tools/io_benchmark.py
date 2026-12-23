"""I/O benchmark: payload throughput, durable writes, and system calls.

    cc -O3 -pthread -o io_client tools/io_client.c
    python3 tools/io_benchmark.py --redis redis-server --redix target/release/rr-node \\
        --client ./io_client --out result.json

Trials are paired, and the server that goes first alternates. Server CPU time and
system calls are read from the kernel's per-process counters, on macOS only.
"""
import argparse
import ctypes
import json
import os
import platform
import socket
import statistics
import struct
import subprocess
import sys
import tempfile
import time

KIB = 1024
PAYLOAD = [(mode, size) for mode in ("get", "set") for size in (KIB, 16 * KIB, 64 * KIB, KIB * KIB)]
DURABLE_CLIENTS = (1, 16, 64)
PAYLOAD_CLIENTS = 4


def counters(pid):
    """Return (user ns, system ns, system calls), or None off macOS."""
    if sys.platform != "darwin":
        return None
    lib = ctypes.CDLL("/usr/lib/libproc.dylib")
    task = ctypes.create_string_buffer(96)
    usage = (ctypes.c_uint64 * 64)()
    if lib.proc_pidinfo(pid, 4, ctypes.c_uint64(0), task, 96) != 96:
        raise SystemExit("cannot read task counters")
    if lib.proc_pid_rusage(pid, 4, usage):
        raise SystemExit("cannot read process usage")
    return usage[2], usage[3], struct.unpack("6Q12i", task.raw)[13]


class Server:
    def __init__(self, command, directory):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            self.port = probe.getsockname()[1]
        self.process = subprocess.Popen(
            [*command, "--port", str(self.port)], cwd=directory, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        )
        for _ in range(250):
            try:
                socket.create_connection(("127.0.0.1", self.port)).close()
                return
            except OSError:
                time.sleep(0.02)
        self.stop()
        raise SystemExit(f"did not start: {command}")

    def stop(self):
        self.process.kill()
        self.process.wait()


def trial(client, server, clients, size, seconds, mode):
    before = counters(server.process.pid)
    done = subprocess.run(
        [client, str(server.port), str(clients), "1", str(size), str(seconds), mode], capture_output=True, text=True
    )
    if done.returncode:
        raise SystemExit(f"client failed: {mode} {size} bytes, {clients} clients: {done.stdout}{done.stderr}")
    row = json.loads(done.stdout)
    after = counters(server.process.pid)
    if before:
        user, system, calls = (b - a for a, b in zip(before, after))
        row["server_cpu_us_per_op"] = (user + system) / 1e3 / row["ops"]
        row["syscalls_per_op"] = calls / row["ops"]
    return row


def main():
    cli = argparse.ArgumentParser()
    cli.add_argument("--redis", required=True)
    cli.add_argument("--redix", required=True)
    cli.add_argument("--client", required=True)
    cli.add_argument("--out", required=True)
    cli.add_argument("--trials", type=int, default=5)
    cli.add_argument("--seconds", type=float, default=0.5)
    args = cli.parse_args()
    redis, redix, client = (os.path.abspath(p) for p in (args.redis, args.redix, args.client))
    started = time.strftime("%Y-%m-%dT%H:%M:%S%z")
    load, rows, running = os.getloadavg(), [], []
    with tempfile.TemporaryDirectory() as root:

        def launch(name, *command):
            directory = os.path.join(root, name)
            os.mkdir(directory)
            running.append(Server(command, directory))
            return running[-1]

        try:
            memory = {
                "redis": launch("redis", redis, "--save", "", "--appendonly", "no"),
                "redix": launch("redix", redix, "--shards", "16"),
            }
            always = ("--save", "", "--appendonly", "yes", "--appendfsync", "always")
            durable = {
                "redis": launch("redis-aof", redis, *always),
                "redix-aof": launch("redix-aof", redix, "--shards", "16", "--aof", "data.aof"),
                "redix-journal": launch("redix-journal", redix, "--shards", "16", "--journal", "data.rrj"),
            }
            cases = [("payload", mode, size, PAYLOAD_CLIENTS, memory) for mode, size in PAYLOAD]
            cases += [("durable", "set", 64, clients, durable) for clients in DURABLE_CLIENTS]
            for number in range(args.trials):
                for suite, mode, size, clients, servers in cases:
                    names = list(servers)
                    for name in names if number % 2 == 0 else reversed(names):
                        row = trial(client, servers[name], clients, size, args.seconds, mode)
                        key = dict(suite=suite, mode=mode, value_bytes=size, clients=clients, server=name)
                        rows.append({**key, "trial": number, **row})
        finally:
            for server in running:
                server.stop()

    keys = ("suite", "mode", "value_bytes", "clients", "server")
    fields = ("rps", "gbps", "server_cpu_us_per_op", "syscalls_per_op")
    groups = {}
    for row in rows:
        groups.setdefault(tuple(row[k] for k in keys), []).append(row)
    medians = [
        {**dict(zip(keys, key)), **{f: statistics.median(r[f] for r in group) for f in fields if f in group[0]}}
        for key, group in groups.items()
    ]
    result = {
        "started": started,
        "platform": platform.platform(),
        "load_at_start": load,
        "trials": args.trials,
        "seconds_per_trial": args.seconds,
        "pipeline": 1,
        "medians": medians,
        "rows": rows,
    }
    with open(args.out, "w") as out:
        json.dump(result, out, indent=1)
        out.write("\n")
    for m in medians:
        print(" ".join(f"{v:.3f}" if isinstance(v, float) else str(v) for v in m.values()))


if __name__ == "__main__":
    main()
