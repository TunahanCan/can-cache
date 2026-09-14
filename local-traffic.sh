#!/usr/bin/env bash
set -euo pipefail

command -v python3 >/dev/null || { echo 'Python 3 is required.' >&2; exit 1; }

# Keep the client in this script, with the same dependency as local-setup.sh.
exec python3 - "$@" <<'PY'
import argparse
import collections
import json
import math
import signal
import socket
import threading
import time
import urllib.request
import uuid


def positive_int(value):
    number = int(value)
    if number <= 0:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return number


def nonnegative_float(value):
    number = float(value)
    if not math.isfinite(number) or number < 0:
        raise argparse.ArgumentTypeError("must be a finite nonnegative number")
    return number


parser = argparse.ArgumentParser(
    prog="./local-traffic.sh",
    description="Continuously send memcached SET/GET traffic through the local agent.",
    epilog="Start the stack with ./local-setup.sh start. Stop traffic with Ctrl-C. "
           "Dashboard: http://127.0.0.1:8080/agent/",
)
parser.add_argument("--heavy", action="store_true",
                    help="target 5 GB of SET values in 300 seconds (16 clients, 256 KiB values)")
parser.add_argument("--target-gb", type=nonnegative_float,
                    help="target successful SET payload in decimal GB; enables heavy defaults")
parser.add_argument("--workers", type=positive_int, help="parallel clients (default: 6; heavy: 16)")
parser.add_argument("--interval", type=nonnegative_float,
                    help="pause between each client's SET/GET cycles, seconds (default: 0.5; heavy: 0)")
parser.add_argument("--duration", type=nonnegative_float,
                    help="send window in seconds; 0 runs until Ctrl-C (default: 0; heavy: 300)")
parser.add_argument("--value-size", type=positive_int,
                    help="value bytes, 64..1048576 (default: 256; heavy: 262144)")
parser.add_argument("--ttl", type=positive_int, default=60,
                    help="key lifetime in seconds, at most 2592000 (default: 60)")
parser.add_argument("--keys", type=positive_int,
                    help="reused keys per client (default: 100; heavy: 4)")
parser.add_argument("--verify-every", type=positive_int,
                    help="check all three nodes every N cycles (default: 10; heavy: 100)")
parser.add_argument("--reconnect-every", type=positive_int,
                    help="renew agent connections every N cycles (default: 10; heavy: 100)")
args = parser.parse_args()
heavy = args.heavy or args.target_gb is not None
defaults = dict(workers=16, interval=0, duration=300, value_size=262144, keys=4,
                verify_every=100, reconnect_every=100) if heavy else dict(
                    workers=6, interval=0.5, duration=0, value_size=256, keys=100,
                    verify_every=10, reconnect_every=10)
for name, value in defaults.items():
    if getattr(args, name) is None:
        setattr(args, name, value)
if heavy and args.target_gb is None:
    args.target_gb = 5
target_bytes = None
if args.target_gb is not None:
    byte_count = args.target_gb * 1_000_000_000
    if not math.isfinite(byte_count) or byte_count < 64:
        parser.error("--target-gb must represent at least 64 bytes and a finite byte count")
    if args.duration <= 0:
        parser.error("a GB target requires --duration greater than zero")
    target_bytes = math.ceil(byte_count)
if not 64 <= args.value_size <= 1048576:
    parser.error("--value-size must be between 64 and 1048576 bytes")
if args.ttl > 2592000:
    parser.error("--ttl must be at most 2592000 (30 days, memcached relative TTL limit)")

HOST = "127.0.0.1"
AGENT_PORT = 11211
NODE_PORTS = (11212, 11213, 11214)
STATUS_URL = f"http://{HOST}:8080/agent/instances"
http = urllib.request.build_opener(urllib.request.ProxyHandler({}))
stop = threading.Event()
lock = threading.Lock()
counts = collections.Counter()
sample = "waiting for the first successful SET/GET"
last_error = ""
run_id = uuid.uuid4().hex[:12]


def status():
    with http.open(STATUS_URL, timeout=2) as response:
        return json.load(response)


class Client:
    def __init__(self, port):
        self.sock = socket.create_connection((HOST, port), timeout=2)
        self.reader = self.sock.makefile("rb")

    def close(self):
        self.reader.close()
        self.sock.close()

    def expect_line(self, expected):
        actual = self.reader.readline(512)
        if actual != expected:
            raise ValueError(f"expected {expected!r}, got {actual!r}")

    def write(self, key, value):
        self.sock.sendall(f"set {key} 0 {args.ttl} {len(value)}\r\n".encode() + value + b"\r\n")
        self.expect_line(b"STORED\r\n")

    def verify(self, key, value):
        self.sock.sendall(f"get {key}\r\n".encode())
        self.expect_line(f"VALUE {key} 0 {len(value)}\r\n".encode())
        actual = self.reader.read(len(value) + 2)
        if actual != value + b"\r\n":
            raise ValueError(f"value mismatch for {key} (received {len(actual)} bytes)")
        self.expect_line(b"END\r\n")


def record_error(context, error):
    global last_error
    with lock:
        counts["errors"] += 1
        last_error = f"{context}: {error}"


def worker(worker_id):
    global sample
    sequence = 0
    # Interleave byte ranges across clients. A failed SET retries its range;
    # only acknowledged values advance the budget, including a partial last value.
    offset = (worker_id - 1) * args.value_size
    client = None
    try:
        while not stop.is_set():
            value_size = args.value_size
            if target_bytes is not None:
                if offset >= target_bytes:
                    break
                due = started + offset / target_bytes * args.duration
                if stop.wait(max(0, due - time.monotonic())):
                    break
                if time.monotonic() - started >= args.duration:
                    break
                value_size = min(value_size, target_bytes - offset)
            sequence += 1
            key = f"local-traffic:{run_id}:{worker_id}:{(sequence - 1) % args.keys}"
            detail = f"worker={worker_id} sequence={sequence} time={time.time_ns()}"
            value = detail.encode()[:value_size].ljust(value_size, b".")
            try:
                if client is None:
                    client = Client(AGENT_PORT)
                client.write(key, value)
                with lock:
                    counts["set"] += 1
                    counts["write_bytes"] += len(value)
                offset += args.workers * args.value_size
                client.verify(key, value)
                with lock:
                    counts["get"] += 1
                    counts["read_bytes"] += len(value)
                    sample = f"{key} => {detail} ({len(value)} bytes)"
                if (sequence - 1) % args.verify_every == 0:
                    for port in NODE_PORTS:
                        if stop.is_set():
                            break
                        peer = None
                        try:
                            peer = Client(port)
                            peer.verify(key, value)
                            with lock:
                                counts[f"read:{port}"] += 1
                        except (OSError, ValueError) as error:
                            record_error(f"worker={worker_id} node={port} key={key}", error)
                        finally:
                            if peer is not None:
                                peer.close()
                # Selection happens on connect. Rotate sessions to exercise the policy
                # and populate the dashboard's recent completed connections.
                if sequence % args.reconnect_every == 0:
                    client.close()
                    client = None
            except (OSError, ValueError) as error:
                record_error(f"worker={worker_id} agent={AGENT_PORT} key={key}", error)
                if client is not None:
                    client.close()
                    client = None
                if stop.wait(max(0.5, args.interval)):
                    break
                continue
            stop.wait(args.interval)
    finally:
        if client is not None:
            client.close()


def report(started, final=False):
    with lock:
        snapshot, current_sample, error = counts.copy(), sample, last_error
    elapsed = max(time.monotonic() - started, 0.001)
    print(f"[{'done' if final else 'traffic'}] {elapsed:.1f}s "
          f"SET={snapshot['set']} GET={snapshot['get']} errors={snapshot['errors']} "
          f"avg={(snapshot['set'] + snapshot['get']) / elapsed:.1f} agent-ops/s", flush=True)
    print(f"[payload] written={snapshot['write_bytes'] / 1e9:.6f} GB "
          f"read={snapshot['read_bytes'] / 1e9:.6f} GB "
          f"avg-write={snapshot['write_bytes'] / elapsed / 1e6:.2f} MB/s", flush=True)
    if target_bytes is not None:
        print(f"[target] {snapshot['write_bytes']}/{target_bytes} bytes "
              f"({snapshot['write_bytes'] / target_bytes:.1%}); "
              f"required={target_bytes / args.duration / 1e6:.2f} MB/s", flush=True)
    print(f"[sample] {current_sample}", flush=True)
    print("[node-read OK] " + " ".join(f"{p}={snapshot[f'read:{p}']}" for p in NODE_PORTS), flush=True)
    if error:
        print(f"[last-error] {error}", flush=True)
    try:
        state = status()
        print(f"[agent] policy={state['agent']['selectionPolicy']} "
              f"healthy={state['healthyInstances']}/{state['totalInstances']} "
              f"active={state['activeConnections']}", flush=True)
        for node in sorted(state["instances"], key=lambda item: item["address"]):
            print(f"  {node['address']} {node['state']} active={node['activeConnections']} "
                  f"connections={node['totalConnections']} "
                  f"in={node['bytesIn']}B out={node['bytesOut']}B", flush=True)
    except (OSError, ValueError, KeyError, TypeError) as error:
        print(f"[status unavailable] {error}", flush=True)


try:
    initial = status()
    expected = {f"{HOST}:{port}" for port in NODE_PORTS}
    actual = {node["address"] for node in initial["instances"]}
    if (not initial["accepting"] or initial["healthyInstances"] != 3
            or initial["totalInstances"] != 3 or actual != expected):
        raise ValueError("agent must accept connections and see the three healthy local nodes")
except (OSError, ValueError, KeyError, TypeError) as error:
    raise SystemExit(f"[startup] {error}\nStart/check the stack: ./local-setup.sh start")

signal.signal(signal.SIGINT, lambda *_: stop.set())
signal.signal(signal.SIGTERM, lambda *_: stop.set())
print(f"[start] {args.workers} clients -> {HOST}:{AGENT_PORT}; "
      f"interval={args.interval}s, value={args.value_size}B, TTL={args.ttl}s, "
      f"at most {args.workers * args.keys} keys, prefix=local-traffic:{run_id}", flush=True)
if target_bytes is not None:
    print(f"[plan] {target_bytes / 1e9:g} GB successful SET payload over a {args.duration:g}s send window "
          f"({target_bytes / args.duration / 1e6:.2f} MB/s). GET and replication add traffic. "
          f"Key pool holds at most {args.workers * args.keys * args.value_size / 1048576:.1f} MiB "
          "of values before encoding/replication overhead.", flush=True)
print("[flow] SET/GET via agent; periodic GET checks via 11212, 11213, 11214. "
      "Node reads use cluster routing; they do not prove local replica storage.", flush=True)
print("[view] http://127.0.0.1:8080/agent/ | ./local-setup.sh logs | Ctrl-C stops traffic", flush=True)
print("[counters] SET/GET/node-read are this run; active is current; total connections and bytes are "
      "lifetime proxy totals (excluding replication).", flush=True)
started = time.monotonic()
threads = [threading.Thread(target=worker, args=(i + 1,)) for i in range(args.workers)]
try:
    for thread in threads:
        thread.start()
    while not stop.is_set():
        remaining = args.duration - (time.monotonic() - started) if args.duration else 2
        if remaining <= 0:
            break
        if stop.wait(min(2, remaining)):
            break
        if args.duration and time.monotonic() - started >= args.duration:
            break
        report(started)
finally:
    stop.set()
    for thread in threads:
        if thread.ident is not None:
            thread.join()
report(started, final=True)
target_missed = target_bytes is not None and counts["write_bytes"] < target_bytes
if target_bytes is not None:
    print(f"[result] Target {'NOT reached' if target_missed else 'reached'}: "
          f"{counts['write_bytes']}/{target_bytes} successful SET payload bytes.", flush=True)
print(f"[stop] Traffic stopped. Test values expire after {args.ttl}s; stack keeps running.", flush=True)
raise SystemExit(1 if counts["errors"] or target_missed else 0)
PY
