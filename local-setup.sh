#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RUNTIME_DIR="${REPO_ROOT}/.local-runtime"
LOG_DIR="${RUNTIME_DIR}/logs"
PID_DIR="${RUNTIME_DIR}/pids"
HOST="127.0.0.1"
AGENT_PROXY_PORT=11211
AGENT_HTTP_PORT=8080
AGENT_REGISTRATION_PORT=11311
MULTICAST_GROUP=239.255.77.77
MULTICAST_PORT=45566
NAMES=(agent app-1 app-2 app-3)
STARTED=()

usage() {
  cat <<'USAGE'
Usage: ./local-setup.sh <start|stop|restart|status|test|logs>

  start    Build once, start 3 cache instances + 1 agent, wait and smoke-test.
  stop     Stop only the processes owned by this script.
  restart  Stop then start with the latest code.
  status   Show process state and registered node health.
  test     Check cluster readiness and run a smoke test through the agent.
  logs     Follow the four process logs (Ctrl-C stops following).

Requires Bash, Python 3, a JDK 25 installation, and local multicast support.
Java is detected from JAVA_BIN, JAVA_HOME, PATH, SDKMAN or Gradle installations.
Overrides: JAVA_BIN=/path/to/jdk-25/bin/java, SKIP_BUILD=1 (use existing builds).
All TCP endpoints bind to 127.0.0.1. Runtime files: .local-runtime/
USAGE
}

require_python() {
  command -v python3 >/dev/null || { echo 'Python 3 is required.' >&2; exit 1; }
}

# The unique JVM argument prevents stale PID files from identifying unrelated PIDs.
is_running() {
  local name="$1" pid marker command_line
  [[ -f "${PID_DIR}/${name}.pid" ]] || return 1
  read -r pid marker < "${PID_DIR}/${name}.pid" || return 1
  [[ "${pid}" =~ ^[1-9][0-9]*$ && "${marker}" =~ ^[a-f0-9]{32}$ ]] || return 1
  command_line="$(ps -ww -p "${pid}" -o args= 2>/dev/null)" || return 1
  [[ " ${command_line} " == *" -Dcan-cache.local-instance=${marker} "* ]]
}

select_java() {
  local candidate version
  local candidates=()
  if [[ -n "${JAVA_BIN:-}" ]]; then
    candidates=("${JAVA_BIN}")
  else
    [[ -z "${JAVA_HOME:-}" ]] || candidates+=("${JAVA_HOME}/bin/java")
    candidates+=("$(command -v java || true)")
    shopt -s nullglob
    candidates+=("${HOME}"/.sdkman/candidates/java/*/bin/java
      "${HOME}"/.gradle/jdks/*/bin/java "${HOME}"/.gradle/jdks/*/*/bin/java
      /usr/lib/jvm/*/bin/java /Library/Java/JavaVirtualMachines/*/Contents/Home/bin/java)
    shopt -u nullglob
  fi
  for candidate in "${candidates[@]}"; do
    [[ -x "${candidate}" ]] || continue
    version="$("${candidate}" -version 2>&1)" || continue
    if [[ "${version}" =~ version\ \"25([.\"-]) ]]; then
      JAVA_BIN="$(python3 -c 'import os, sys; print(os.path.realpath(sys.argv[1]))' "${candidate}")"
      echo "[java] ${JAVA_BIN}"
      return 0
    fi
  done
  echo 'JDK 25 was not found. Set JAVA_BIN=/path/to/jdk-25/bin/java.' >&2
  return 1
}

check_ports() {
  python3 - "${HOST}" "${MULTICAST_PORT}" <<'PY'
import socket
import sys

host, multicast_port = sys.argv[1], int(sys.argv[2])
ports = [11211, 11311, 8080, 11212, 11213, 11214, 8081, 8082, 8083, 18081, 18082, 18083]
checks = [(socket.SOCK_STREAM, host, port) for port in ports]
checks.append((socket.SOCK_DGRAM, "", multicast_port))
for kind, address, port in checks:
    with socket.socket(socket.AF_INET, kind) as sock:
        if kind == socket.SOCK_STREAM:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind((address, port))
        except OSError as error:
            protocol = "TCP" if kind == socket.SOCK_STREAM else "UDP"
            raise SystemExit(f"[ports] {protocol} port {port} is unavailable: {error}")
print("[ports] local ports are available")
PY
}

build_apps() {
  if [[ "${SKIP_BUILD:-0}" == 1 ]]; then
    echo '[build] using existing builds (SKIP_BUILD=1)'
  else
    echo '[build] packaging agent and cache application'
    env JAVA_HOME="$(dirname "$(dirname "${JAVA_BIN}")")" \
      "${REPO_ROOT}/gradlew" -p "${REPO_ROOT}" --console=plain \
      :can-cache-agent:quarkusBuild :can-cache-application:quarkusBuild
  fi
  local module
  for module in can-cache-agent can-cache-application; do
    [[ -f "${REPO_ROOT}/${module}/build/quarkus-app/quarkus-run.jar" ]] || {
      echo "[build] missing ${module}/build/quarkus-app/quarkus-run.jar" >&2
      return 1
    }
  done
}

start_process() {
  local name="$1" marker pid
  shift
  marker="$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
  pid="$(python3 - "${LOG_DIR}/${name}.log" \
    "${JAVA_BIN}" -Xms64m -Xmx256m -XX:ActiveProcessorCount=2 \
    --enable-native-access=ALL-UNNAMED \
    --add-opens=java.base/java.lang=ALL-UNNAMED \
    --add-opens=java.base/java.lang.invoke=ALL-UNNAMED \
    "-Dcan-cache.local-instance=${marker}" \
    -Dquarkus.http.host="${HOST}" -Dquarkus.log.file.enabled=false \
    "$@" <<'PY'
import subprocess
import sys

with open(sys.argv[1], "wb") as log:
    process = subprocess.Popen(sys.argv[2:], stdin=subprocess.DEVNULL,
                               stdout=log, stderr=subprocess.STDOUT,
                               start_new_session=True)
print(process.pid)
PY
  )"
  printf '%s %s\n' "${pid}" "${marker}" > "${PID_DIR}/${name}.pid"
  STARTED+=("${name}")
  sleep 0.5
  if ! is_running "${name}"; then
    echo "[${name}] failed to start; see ${LOG_DIR}/${name}.log" >&2
    tail -n 30 "${LOG_DIR}/${name}.log" >&2
    return 1
  fi
  echo "[${name}] started (pid=${pid})"
}

stop_process() {
  local name="$1" pid marker
  if ! is_running "${name}"; then
    rm -f "${PID_DIR}/${name}.pid"
    echo "[${name}] stopped (or stale PID file)"
    return
  fi
  read -r pid marker < "${PID_DIR}/${name}.pid"
  echo "[${name}] stopping (pid=${pid})"
  kill "${pid}" 2>/dev/null || true
  local attempt
  for ((attempt=0; attempt<40; attempt++)); do
    is_running "${name}" || break
    sleep 0.25
  done
  if is_running "${name}"; then
    kill -9 "${pid}" 2>/dev/null || true
    for ((attempt=0; attempt<20; attempt++)); do
      is_running "${name}" || break
      sleep 0.1
    done
  fi
  if is_running "${name}"; then
    echo "[${name}] could not stop pid=${pid}; keeping its PID file" >&2
    return 1
  fi
  rm -f "${PID_DIR}/${name}.pid"
}

cleanup_start() {
  local status=$? index
  trap - EXIT INT TERM
  if (( status != 0 )); then
    echo "[start] startup failed; stopping newly started processes. Logs: ${LOG_DIR}" >&2
    for ((index=${#STARTED[@]}-1; index>=0; index--)); do
      stop_process "${STARTED[index]}"
    done
  fi
  exit "${status}"
}

wait_for_ready() {
  echo '[wait] three healthy registered nodes and complete cluster membership'
  python3 - "${LOG_DIR}" "${HOST}" "${AGENT_HTTP_PORT}" <<'PY'
import json
import pathlib
import socket
import sys
import time
import urllib.request

logs, host, http_port = pathlib.Path(sys.argv[1]), sys.argv[2], int(sys.argv[3])
expected = {f"{host}:{port}" for port in (11212, 11213, 11214)}
# Ignore HTTP_PROXY for these strictly local health checks.
http = urllib.request.build_opener(urllib.request.ProxyHandler({}))
deadline = time.monotonic() + 60
last_error = "not yet ready"
while time.monotonic() < deadline:
    try:
        with http.open(f"http://{host}:{http_port}/agent/instances", timeout=2) as response:
            state = json.load(response)
        actual = {node["address"] for node in state["instances"]}
        if state["totalInstances"] != 3 or state["healthyInstances"] != 3 or actual != expected:
            raise ValueError(f"agent sees {state['healthyInstances']}/{state['totalInstances']} healthy nodes: {sorted(actual)}")
        if not state["accepting"] or not state["registrationListening"]:
            raise ValueError("agent proxy or registration is not ready")
        for node in (1, 2, 3):
            log = (logs / f"app-{node}.log").read_text(errors="replace")
            for peer in (1, 2, 3):
                if peer != node and f"Discovered new cluster member local-node-{peer} at" not in log:
                    raise ValueError(f"node {node} has not discovered node {peer}; check local multicast support")
            for port in (11211 + node, 8080 + node, 18080 + node):
                with socket.create_connection((host, port), timeout=1):
                    pass
        print("[wait] all three nodes are healthy and have discovered one another")
        break
    except (OSError, ValueError, KeyError) as error:
        last_error = str(error)
        time.sleep(0.5)
else:
    raise SystemExit(f"[wait] timed out: {last_error}. Inspect {logs}")
PY
}

test_stack() {
  local name
  for name in "${NAMES[@]}"; do
    is_running "${name}" || { echo "[test] ${name} is not running; use ./local-setup.sh start" >&2; return 1; }
  done
  wait_for_ready
  python3 - "${HOST}" "${AGENT_PROXY_PORT}" <<'PY'
import socket
import sys
import uuid

host, proxy_port = sys.argv[1], int(sys.argv[2])
key = f"local-smoke:{uuid.uuid4().hex}".encode()

def request(port, command, expected):
    with socket.create_connection((host, port), timeout=5) as sock:
        sock.settimeout(5)
        sock.sendall(command)
        response = b""
        while len(response) < len(expected):
            chunk = sock.recv(4096)
            if not chunk:
                break
            response += chunk
        if response != expected:
            raise AssertionError(f"port {port}: expected {expected!r}, got {response!r}")

try:
    request(proxy_port, b"add " + key + b" 7 60 2\r\nok\r\n", b"STORED\r\n")
    request(proxy_port, b"add " + key + b" 7 60 3\r\nbad\r\n", b"NOT_STORED\r\n")
    for port in (proxy_port, 11212, 11213, 11214):
        request(port, b"get " + key + b"\r\n", b"VALUE " + key + b" 7 2\r\nok\r\nEND\r\n")
    request(proxy_port, b"set " + key + b" 9 60 3\r\nnew\r\n", b"STORED\r\n")
    for port in (proxy_port, 11212, 11213, 11214):
        request(port, b"get " + key + b"\r\n", b"VALUE " + key + b" 9 3\r\nnew\r\nEND\r\n")
    request(proxy_port, b"delete " + key + b"\r\n", b"DELETED\r\n")
    for port in (proxy_port, 11212, 11213, 11214):
        request(port, b"get " + key + b"\r\n", b"END\r\n")
except (OSError, AssertionError) as error:
    raise SystemExit(f"[test] failed: {error}")
finally:
    # Only our unique key is touched; TTL also bounds cleanup if the stack fails.
    try:
        with socket.create_connection((host, proxy_port), timeout=2) as sock:
            sock.sendall(b"delete " + key + b" noreply\r\n")
    except OSError:
        pass
print("[test] passed: add, duplicate add, get, set, delete through agent; reads on all three nodes")
PY
}

start_all() {
  mkdir -p "${LOG_DIR}" "${PID_DIR}"
  local name running=0 node
  for name in "${NAMES[@]}"; do
    if is_running "${name}"; then running=$((running + 1)); fi
  done
  if (( running == 4 )); then
    echo '[start] all four processes are already running'
    test_stack
    return
  elif (( running != 0 )); then
    echo '[start] part of the stack is running; use ./local-setup.sh restart to replace it.' >&2
    return 1
  fi
  select_java
  check_ports
  build_apps
  # Cover failures, Ctrl-C and termination after any process has been launched.
  trap cleanup_start EXIT
  trap 'exit 130' INT
  trap 'exit 143' TERM
  start_process agent \
    -Dquarkus.http.port="${AGENT_HTTP_PORT}" \
    -Dagent.listen.host="${HOST}" -Dagent.listen.port="${AGENT_PROXY_PORT}" \
    -Dagent.registration.host="${HOST}" -Dagent.registration.port="${AGENT_REGISTRATION_PORT}" \
    -Dagent.registration.token=local-setup-token \
    -Dagent.discovery.enabled=false -Dagent.dashboard.mode=off \
    -jar "${REPO_ROOT}/can-cache-agent/build/quarkus-app/quarkus-run.jar"
  for node in 1 2 3; do
    start_process "app-${node}" \
      -Dquarkus.http.port="$((8080 + node))" \
      -Dapp.network.host="${HOST}" -Dapp.network.port="$((11211 + node))" \
      -Dapp.cluster.replication.bind-host="${HOST}" \
      -Dapp.cluster.replication.advertise-host="${HOST}" \
      -Dapp.cluster.replication.port="$((18080 + node))" \
      -Dapp.cluster.replication-factor=3 \
      -Dapp.cluster.discovery.node-id="local-node-${node}" \
      -Dapp.cluster.discovery.multicast-group="${MULTICAST_GROUP}" \
      -Dapp.cluster.discovery.multicast-port="${MULTICAST_PORT}" \
      -Dapp.cluster.discovery.heartbeat-interval-millis=1000 \
      -Dapp.agent.enabled=true -Dapp.agent.host="${HOST}" \
      -Dapp.agent.port="${AGENT_PROXY_PORT}" \
      -Dapp.agent.registration-port="${AGENT_REGISTRATION_PORT}" \
      -Dapp.agent.registration-token=local-setup-token \
      -Dapp.agent.advertised-host="${HOST}" \
      -jar "${REPO_ROOT}/can-cache-application/build/quarkus-app/quarkus-run.jar"
  done
  test_stack
  trap - EXIT INT TERM
  echo 'Local stack ready:'
  echo "  Client endpoint: ${HOST}:${AGENT_PROXY_PORT}"
  echo "  Agent dashboard: http://${HOST}:${AGENT_HTTP_PORT}/agent/"
  echo "  Cache nodes:     ${HOST}:11212, ${HOST}:11213, ${HOST}:11214"
  echo "  Logs:            ${LOG_DIR}"
}

stop_all() {
  local name
  for name in app-3 app-2 app-1 agent; do stop_process "${name}"; done
}

status_all() {
  local name pid marker
  for name in "${NAMES[@]}"; do
    if is_running "${name}"; then
      read -r pid marker < "${PID_DIR}/${name}.pid"
      echo "[${name}] running (pid=${pid})"
    else
      echo "[${name}] stopped"
    fi
  done
  if is_running agent; then
    python3 - "${HOST}" "${AGENT_HTTP_PORT}" <<'PY'
import json
import sys
import urllib.request

try:
    http = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with http.open(f"http://{sys.argv[1]}:{sys.argv[2]}/agent/instances", timeout=3) as response:
        status = json.load(response)
    print(f"[health] {status['healthyInstances']}/{status['totalInstances']} registered nodes healthy")
except (OSError, ValueError, KeyError) as error:
    print(f"[health] unavailable: {error}")
PY
  fi
}

main() {
  case "${1:-}" in
    start|stop|restart|status|test) require_python ;;
    logs|-h|--help|help) ;;
    *) usage >&2; exit 1 ;;
  esac
  case "${1}" in
    start) start_all ;;
    stop) stop_all ;;
    restart) stop_all; start_all ;;
    status) status_all ;;
    test) test_stack ;;
    logs) mkdir -p "${LOG_DIR}"; tail -n 60 -F "${LOG_DIR}"/{agent,app-1,app-2,app-3}.log ;;
    -h|--help|help) usage ;;
  esac
}

main "$@"
