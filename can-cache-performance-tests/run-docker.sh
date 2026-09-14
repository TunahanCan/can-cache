#!/usr/bin/env bash
set -euo pipefail
script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
profile=small
if [[ $# -gt 0 && $1 != -* ]]; then profile=$1; shift; fi
if [[ ${1:-} == -- ]]; then shift; fi
if [[ ${1:-} == -h || ${1:-} == --help ]]; then
  cat <<'HELP'
Usage: run-docker.sh [small|medium|large|xl|heavy] [-- LOAD_OPTIONS]
Starts an isolated agent + APP_COUNT cache nodes, waits for cross-node data,
runs the Java load generator, and removes only its own Compose stack.
Requires Docker Compose v2 and Python 3; no host JDK or JMeter needed.
APP_COUNT=2|3|4|8 (default 3), KEEP_STACK=1, WAIT_TIMEOUT_SECONDS=120.
TARGET_HOST defaults to can-cache-agent, TARGET_PORT to 11211.
WORKERS/PAYLOAD_SIZE/KEYS_PER_WORKER/READ_PERCENT/DURATION_SECONDS/WARMUP_SECONDS/
TARGET_GB/TTL_SECONDS/RECONNECT_EVERY/CONNECT_TIMEOUT_MILLIS/READ_TIMEOUT_MILLIS
are accepted. RESULT_FILE or --result must name a JSON file under this module's results/.
Arguments after -- use the same Java runner options as run-local.sh.
HELP
  exit 0
fi
case ${profile} in small|medium|large|xl|heavy) ;; *) echo "Unknown profile: ${profile}" >&2; exit 2 ;; esac
command -v python3 >/dev/null || { echo 'Python 3 is required.' >&2; exit 1; }
command -v docker >/dev/null || { echo 'Docker is required.' >&2; exit 1; }
docker compose version >/dev/null
mkdir -p "${script_dir}/results"
project="can-cache-perf-$(date -u +%Y%m%d%H%M%S)-$$"
compose_file="${script_dir}/results/${project}.compose.json"
result="${RESULT_FILE:-${script_dir}/results/${profile}-$(date -u +%Y%m%dT%H%M%SZ)-$$.json}"
forwarded=()
while (( $# > 0 )); do
  if [[ $1 == --result ]]; then
    (( $# >= 2 )) || { echo 'Missing --result path.' >&2; exit 2; }
    result=$2
    shift 2
  else
    forwarded+=("$1")
    shift
  fi
done
result_name="$(python3 - "${script_dir}/results" "${result}" <<'PY'
import pathlib
import sys
root, target = map(lambda p: pathlib.Path(p).resolve(), sys.argv[1:])
if target.parent != root or target.suffix != '.json':
    raise SystemExit('RESULT_FILE must be a .json file directly inside performance-tests/results/')
print(target.name)
PY
)"
python3 "${script_dir}/compose.py" > "${compose_file}"
compose=(docker compose -p "${project}" -f "${compose_file}")
cleanup() {
  status=$?
  trap - EXIT
  if (( status != 0 )); then "${compose[@]}" logs --no-color > "${script_dir}/results/${project}.log" 2>&1 || true; fi
  if [[ ${KEEP_STACK:-0} == 1 ]]; then
    echo "[stack] retained; remove with: docker compose -p ${project} -f ${compose_file} down --remove-orphans" >&2
  else
    "${compose[@]}" down --remove-orphans >/dev/null 2>&1 || true
    rm -f "${compose_file}"
  fi
  exit "${status}"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
apps=(can-cache-agent)
for ((i=1; i<=${APP_COUNT:-3}; i++)); do apps+=("can-cache-app-${i}"); done
"${compose[@]}" build "${apps[@]}" performance
"${compose[@]}" up -d "${apps[@]}"
"${compose[@]}" run --rm -T wait-for-agent
args=(--profile "${profile}" --host "${TARGET_HOST:-can-cache-agent}" --port "${TARGET_PORT:-11211}" --result "/results/${result_name}")
for mapping in PAYLOAD_SIZE:value-size WORKERS:workers KEYS_PER_WORKER:keys READ_PERCENT:read-percent \
  DURATION_SECONDS:duration WARMUP_SECONDS:warmup TARGET_GB:target-gb TTL_SECONDS:ttl \
  RECONNECT_EVERY:reconnect-every CONNECT_TIMEOUT_MILLIS:connect-timeout-ms READ_TIMEOUT_MILLIS:read-timeout-ms; do
  variable=${mapping%%:*}; option=${mapping#*:}
  [[ -z ${!variable:-} ]] || args+=("--${option}" "${!variable}")
done
if [[ -n ${CONNECTION_MODE:-} ]]; then
  case ${CONNECTION_MODE} in
    single) args+=(--reconnect-every 0) ;;
    separate) args+=(--reconnect-every 1) ;;
    *) echo 'CONNECTION_MODE must be single or separate.' >&2; exit 2 ;;
  esac
fi
"${compose[@]}" run --rm -T performance "${args[@]}" "${forwarded[@]}"
echo "[result] ${result}"
