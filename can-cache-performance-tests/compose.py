#!/usr/bin/env python3
"""Generate isolated Compose JSON (also valid YAML); never interpret env as YAML."""
import json
import os
from pathlib import Path

root = str(Path(__file__).resolve().parent.parent)
count = int(os.environ.get("APP_COUNT", "3"))
if count not in (2, 3, 4, 8):
    raise SystemExit("APP_COUNT must be 2, 3, 4 or 8")
agent = {
    "build": {"context": root, "dockerfile": "Dockerfile.agent"},
    "environment": {
        "AGENT_LISTEN_HOST": "0.0.0.0", "AGENT_LISTEN_PORT": "11211",
        "AGENT_REGISTRATION_ENABLED": "true", "AGENT_REGISTRATION_HOST": "0.0.0.0",
        "AGENT_REGISTRATION_PORT": "11311", "AGENT_REGISTRATION_TOKEN": "performance-test-token",
        "AGENT_DISCOVERY_ENABLED": "false", "AGENT_DASHBOARD_MODE": "off",
        "QUARKUS_HTTP_HOST": "0.0.0.0", "QUARKUS_LOG_LEVEL": "INFO",
    },
}
services = {"can-cache-agent": agent}
for index in range(1, count + 1):
    name = f"can-cache-app-{index}"
    services[name] = {
        "build": {"context": root, "dockerfile": "Dockerfile"},
        "depends_on": ["can-cache-agent"],
        "environment": {
            "QUARKUS_HTTP_HOST": "0.0.0.0", "APP_NETWORK_HOST": "0.0.0.0", "APP_NETWORK_PORT": "11212",
            "APP_AGENT_ENABLED": "true", "APP_AGENT_HOST": "can-cache-agent", "APP_AGENT_PORT": "11211",
            "APP_AGENT_REGISTRATION_PORT": "11311", "APP_AGENT_REGISTRATION_TOKEN": "performance-test-token",
            "APP_AGENT_ADVERTISED_HOST": name, "APP_CLUSTER_DISCOVERY_NODE_ID": name,
            "APP_CLUSTER_REPLICATION_FACTOR": os.environ.get("REPLICATION_FACTOR", "3"),
            "APP_CLUSTER_REPLICATION_ADVERTISE_HOST": name, "APP_CLUSTER_REPLICATION_PORT": "18080",
            "APP_CLUSTER_COORDINATION_ANTI_ENTROPY_INTERVAL_MILLIS": os.environ.get("ANTI_ENTROPY_INTERVAL_MILLIS", "30000"),
            "APP_CLUSTER_COORDINATION_REMOTE_NODE_POOL_SIZE": os.environ.get("REMOTE_NODE_POOL_SIZE", "0"),
            "APP_CLUSTER_COORDINATION_REMOTE_NODE_REQUEST_QUEUE_CAPACITY": os.environ.get("REMOTE_NODE_REQUEST_QUEUE_CAPACITY", "0"),
            "APP_CLUSTER_READ_REPAIR_ENABLED": os.environ.get("READ_REPAIR_ENABLED", "true"),
            "APP_CLUSTER_READ_REPAIR_MODE": os.environ.get("READ_REPAIR_MODE", "FAST"),
        },
    }
services["wait-for-agent"] = {
    "image": "python:3.13-alpine", "entrypoint": ["python", "/wait-ready.py"],
    "environment": {"APP_COUNT": str(count), "WAIT_TIMEOUT_SECONDS": os.environ.get("WAIT_TIMEOUT_SECONDS", "120")},
    "volumes": [f"{root}/can-cache-performance-tests/wait-ready.py:/wait-ready.py:ro"],
}
services["performance"] = {
    "build": {"context": root, "dockerfile": "can-cache-performance-tests/Dockerfile"},
    "volumes": [f"{root}/can-cache-performance-tests/results:/results"],
    "user": f"{os.getuid()}:{os.getgid()}",
}
print(json.dumps({"services": services}, indent=2))
