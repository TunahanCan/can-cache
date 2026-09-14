#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
MODE=local
APP_COUNT="${APP_COUNT:-3}"
WAIT_TIMEOUT_SECONDS="${WAIT_TIMEOUT_SECONDS:-60}"
DESTRUCTIVE=false
BUILD=true
GRADLE_ARGS=()
COMPOSE_FILE=
PROJECT=
REPORT_DIR=

usage() {
  cat <<'USAGE'
Usage: ./can-cache-integration-tests/run-integration-tests.sh [options] [-- Gradle options]

  --local          Use the running local-setup.sh stack (default); never starts/stops it.
  --docker         Build an isolated Docker Compose cluster and remove it after the run.
  --nodes N        Application count, 2..16 (default: APP_COUNT or 3).
  --timeout N      Readiness/repair deadline in seconds (default: 60).
  --destructive    Include flush_all tests, which remove ALL data in the target cluster.
  --no-build       Reuse existing Docker images (local mode never rebuilds applications).
  --print-compose  Print the generated Docker configuration without starting anything.
  -h, --help       Show this help.

Local: ./local-setup.sh start
       ./can-cache-integration-tests/run-integration-tests.sh --local
Docker: ./can-cache-integration-tests/run-integration-tests.sh --docker --nodes 3

CAN_CACHE_* environment variables override local endpoints; see README.md.
JAVA_BIN or JAVA_HOME selects JDK 25. Docker always includes destructive tests
because its cluster is isolated. Test failures produce a nonzero exit code.
USAGE
}

while (($#)); do
  case "$1" in
    --local) MODE=local; shift ;;
    --docker) MODE=docker; shift ;;
    --print-compose) MODE=print; shift ;;
    --nodes|--timeout)
      option="$1"
      (($# >= 2)) || { echo "Missing value for ${option}" >&2; exit 2; }
      if [[ "$option" == --nodes ]]; then APP_COUNT="$2"; else WAIT_TIMEOUT_SECONDS="$2"; fi
      shift 2 ;;
    --destructive) DESTRUCTIVE=true; shift ;;
    --no-build) BUILD=false; shift ;;
    -h|--help) usage; exit 0 ;;
    --) shift; GRADLE_ARGS=("$@"); break ;;
    *) echo "Unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done
[[ "$APP_COUNT" =~ ^([2-9]|1[0-6])$ ]] || { echo 'APP_COUNT/--nodes must be 2..16.' >&2; exit 2; }
[[ "$WAIT_TIMEOUT_SECONDS" =~ ^[1-9][0-9]{0,2}$ ]] && ((10#$WAIT_TIMEOUT_SECONDS <= 600)) || {
  echo '--timeout must be 1..600 seconds.' >&2; exit 2;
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
      "${HOME}"/.gradle/jdks/*/bin/java "${HOME}"/.gradle/jdks/*/*/bin/java /usr/lib/jvm/*/bin/java)
    shopt -u nullglob
  fi
  for candidate in "${candidates[@]}"; do
    [[ -x "$candidate" ]] || continue
    version="$("$candidate" -version 2>&1)" || continue
    if [[ "$version" =~ version\ \"25([.\"-]) ]]; then
      # Resolving symlinks matters when PATH points at /usr/bin/java.
      candidate="$(readlink -f "$candidate")"
      export JAVA_HOME="$(cd "$(dirname "$candidate")/.." && pwd)"
      export PATH="${JAVA_HOME}/bin:${PATH}"
      return
    fi
  done
  echo 'JDK 25 not found. Set JAVA_BIN=/path/to/jdk25/bin/java.' >&2
  exit 1
}

generate_compose() {
  cat <<YAML
services:
  can-cache-agent:
    build:
      context: "${REPO_ROOT}"
      dockerfile: Dockerfile.agent
    image: can-cache-agent:integration
    environment:
      AGENT_LISTEN_HOST: 0.0.0.0
      AGENT_LISTEN_PORT: "11211"
      AGENT_SELECTION_POLICY: LEAST_CONN
      AGENT_REGISTRATION_ENABLED: "true"
      AGENT_REGISTRATION_HOST: 0.0.0.0
      AGENT_REGISTRATION_PORT: "11311"
      AGENT_REGISTRATION_TOKEN: integration-test-token
      AGENT_DISCOVERY_ENABLED: "false"
      AGENT_DASHBOARD_MODE: "off"
      QUARKUS_HTTP_HOST: 0.0.0.0
YAML
  local index
  for ((index=1; index<=APP_COUNT; index++)); do
    cat <<YAML
  can-cache-app-${index}:
    build:
      context: "${REPO_ROOT}"
      dockerfile: Dockerfile
    image: can-cache-app:integration
    environment:
      QUARKUS_HTTP_HOST: 0.0.0.0
      QUARKUS_HTTP_PORT: "8080"
      APP_NETWORK_HOST: 0.0.0.0
      APP_NETWORK_PORT: "11212"
      APP_AGENT_ENABLED: "true"
      APP_AGENT_HOST: can-cache-agent
      APP_AGENT_PORT: "11211"
      APP_AGENT_REGISTRATION_PORT: "11311"
      APP_AGENT_REGISTRATION_TOKEN: integration-test-token
      APP_AGENT_ADVERTISED_HOST: can-cache-app-${index}
      APP_CLUSTER_DISCOVERY_NODE_ID: can-cache-app-${index}
      APP_CLUSTER_DISCOVERY_HEARTBEAT_INTERVAL_MILLIS: "1000"
      APP_CLUSTER_DISCOVERY_FAILURE_TIMEOUT_MILLIS: "10000"
      APP_CLUSTER_REPLICATION_ADVERTISE_HOST: can-cache-app-${index}
      APP_CLUSTER_REPLICATION_PORT: "18080"
      APP_CLUSTER_COORDINATION_ANTI_ENTROPY_INTERVAL_MILLIS: "1000"
    depends_on:
      - can-cache-agent
YAML
  done
  cat <<YAML
  integration-tests:
    build:
      context: "${REPO_ROOT}"
      dockerfile: can-cache-integration-tests/Dockerfile
    image: can-cache-integration-tests:integration
    depends_on:
      - can-cache-agent
YAML
  for ((index=1; index<=APP_COUNT; index++)); do echo "      - can-cache-app-${index}"; done
  cat <<YAML
    environment:
      CAN_CACHE_HOST: can-cache-agent
      CAN_CACHE_PORT: "11211"
      CAN_CACHE_AGENT_HOST: can-cache-agent
      CAN_CACHE_AGENT_HTTP_PORT: "8080"
      CAN_CACHE_APP_COUNT: "${APP_COUNT}"
      CAN_CACHE_WAIT_TIMEOUT_SECONDS: "${WAIT_TIMEOUT_SECONDS}"
      CAN_CACHE_RUN_DESTRUCTIVE: "true"
YAML
  for ((index=1; index<=APP_COUNT; index++)); do
    cat <<YAML
      CAN_CACHE_APP_${index}_HOST: can-cache-app-${index}
      CAN_CACHE_APP_${index}_PORT: "11212"
      CAN_CACHE_APP_${index}_HTTP_PORT: "8080"
      CAN_CACHE_APP_${index}_REPLICATION_PORT: "18080"
YAML
  done
  echo '    command: ["./gradlew", "--no-daemon", ":can-cache-integration-tests:integrationTest"]'
}

if [[ "$MODE" == print ]]; then generate_compose; exit 0; fi
if [[ "$MODE" == local ]]; then
  select_java
  export CAN_CACHE_APP_COUNT="${CAN_CACHE_APP_COUNT:-${APP_COUNT}}"
  export CAN_CACHE_WAIT_TIMEOUT_SECONDS="${CAN_CACHE_WAIT_TIMEOUT_SECONDS:-${WAIT_TIMEOUT_SECONDS}}"
  export CAN_CACHE_RUN_DESTRUCTIVE="${DESTRUCTIVE}"
  echo "[integration] Existing topology: ${CAN_CACHE_HOST:-127.0.0.1}:${CAN_CACHE_PORT:-11211}, nodes=${CAN_CACHE_APP_COUNT}"
  echo "[integration] Destructive flush tests: ${DESTRUCTIVE}"
  echo "[report] ${SCRIPT_DIR}/build/reports/tests/integrationTest/index.html"
  exec "${REPO_ROOT}/gradlew" -p "${REPO_ROOT}" --no-daemon :can-cache-integration-tests:integrationTest "${GRADLE_ARGS[@]}"
fi

command -v docker >/dev/null || { echo 'Docker with the Compose plugin is required for --docker.' >&2; exit 1; }
docker compose version >/dev/null
docker info >/dev/null
((${#GRADLE_ARGS[@]} == 0)) || { echo 'Extra Gradle arguments are supported in --local mode only.' >&2; exit 2; }
COMPOSE_FILE="$(mktemp "${TMPDIR:-/tmp}/can-cache-integration.XXXXXX.yml")"
PROJECT="can-cache-it-$(date +%s)-$$"
REPORT_DIR="${SCRIPT_DIR}/build/docker-runs/${PROJECT}"
mkdir -p "$REPORT_DIR"
cleanup() {
  local status=$?
  trap - EXIT INT TERM
  docker compose -p "$PROJECT" -f "$COMPOSE_FILE" logs --no-color > "${REPORT_DIR}/services.log" 2>&1 || true
  docker compose -p "$PROJECT" -f "$COMPOSE_FILE" cp integration-tests:/workspace/can-cache-integration-tests/build/reports "$REPORT_DIR/" >/dev/null 2>&1 || true
  docker compose -p "$PROJECT" -f "$COMPOSE_FILE" cp integration-tests:/workspace/can-cache-integration-tests/build/test-results "$REPORT_DIR/" >/dev/null 2>&1 || true
  docker compose -p "$PROJECT" -f "$COMPOSE_FILE" down --remove-orphans -v >/dev/null 2>&1 || true
  rm -f "$COMPOSE_FILE"
  echo "[report] ${REPORT_DIR}"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
generate_compose > "$COMPOSE_FILE"
if [[ "$BUILD" == true ]]; then docker compose -p "$PROJECT" -f "$COMPOSE_FILE" build; fi
docker compose -p "$PROJECT" -f "$COMPOSE_FILE" up --no-build --abort-on-container-exit --exit-code-from integration-tests
