#!/usr/bin/env python3
"""Docker-only readiness: exact healthy membership plus cross-node visibility."""
import json
import os
import socket
import time
import urllib.request
import uuid

expected = int(os.environ.get("APP_COUNT", "3"))
deadline = time.monotonic() + float(os.environ.get("WAIT_TIMEOUT_SECONDS", "120"))
http = urllib.request.build_opener(urllib.request.ProxyHandler({}))
key = f"perf-ready-{uuid.uuid4().hex}".encode()
value = b"ready\r\nthrough-every-node"
last_error = "not checked"

while time.monotonic() < deadline:
    try:
        with http.open("http://can-cache-agent:8080/agent/instances", timeout=2) as response:
            state = json.load(response)
        expected_addresses = {f"can-cache-app-{i}:11212" for i in range(1, expected + 1)}
        if (state["totalInstances"] != expected or state["healthyInstances"] != expected
                or not state["accepting"] or not state["registrationListening"]
                or {node["address"] for node in state["instances"]} != expected_addresses):
            raise ValueError("Waiting for exact healthy agent membership")
        with socket.create_connection(("can-cache-agent", 11211), timeout=3) as conn:
            conn.sendall(b"set " + key + b" 0 60 " + str(len(value)).encode() + b"\r\n" + value + b"\r\n")
            with conn.makefile("rb") as reader:
                if reader.readline(1024) != b"STORED\r\n":
                    raise ValueError("Agent probe SET was not acknowledged")
        for i in range(1, expected + 1):
            with socket.create_connection((f"can-cache-app-{i}", 11212), timeout=3) as conn:
                conn.sendall(b"get " + key + b"\r\n")
                with conn.makefile("rb") as reader:
                    if (reader.readline(1024) != b"VALUE " + key + b" 0 " + str(len(value)).encode() + b"\r\n"
                            or reader.read(len(value) + 2) != value + b"\r\n"
                            or reader.readline(1024) != b"END\r\n"):
                        raise ValueError(f"Node {i} cannot read the agent probe value")
        print(f"Ready: {expected} healthy nodes with exact cross-node data visibility", flush=True)
        break
    except (OSError, ValueError, KeyError) as error:
        last_error = str(error)
        time.sleep(.5)
else:
    raise SystemExit(f"Readiness timed out: {last_error}")
