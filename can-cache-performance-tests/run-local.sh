#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "${script_dir}/.." && pwd)"
profile=small
if [[ $# -gt 0 && $1 != -* ]]; then profile=$1; shift; fi
if [[ ${1:-} == -- ]]; then shift; fi
if [[ ${1:-} == -h || ${1:-} == --help ]]; then
  cat <<'HELP'
Usage: run-local.sh [small|medium|large|xl|heavy] [-- OPTIONS]
Runs against an existing agent (default 127.0.0.1:11211). Requires JDK 25.
  --workers N --value-size N --keys N --read-percent N
  --duration SECONDS --warmup SECONDS --target-gb GB
  --host HOST --port PORT --reconnect-every N --ttl SECONDS
  --connect-timeout-ms N --read-timeout-ms N --report-interval SECONDS
  --max-error-rate FRACTION --max-p95-ms N --max-p99-ms N --min-ops N
  --result PATH
Heavy defaults: 16 workers, 256 KiB values, 4 keys/client, 50% reads,
5 GB acknowledged SET values in 300 measured seconds, 5-second warmup.
0 disables --target-gb pacing, --reconnect-every, and latency/throughput gates.
Environment: JAVA_BIN/JAVA_HOME, TARGET_HOST, TARGET_PORT, PAYLOAD_SIZE,
WORKERS, KEYS_PER_WORKER, READ_PERCENT, DURATION_SECONDS, WARMUP_SECONDS,
TARGET_GB, TTL_SECONDS, RECONNECT_EVERY, CONNECT_TIMEOUT_MILLIS,
READ_TIMEOUT_MILLIS, RESULT_FILE. CLI options override environment values.
JSON result defaults to results/<profile>-<UTC timestamp>-<pid>.json.
Exit: 0 passed, 1 test/build failure, 2 invalid options. No JMeter required.
HELP
  exit 0
fi

candidates=()
if [[ -n ${JAVA_BIN:-} ]]; then
  candidates=("${JAVA_BIN}")
else
  [[ -z ${JAVA_HOME:-} ]] || candidates+=("${JAVA_HOME}/bin/java")
  candidates+=("$(command -v java || true)")
  shopt -s nullglob
  candidates+=("${HOME}"/.sdkman/candidates/java/*/bin/java "${HOME}"/.gradle/jdks/*/bin/java
    "${HOME}"/.gradle/jdks/*/*/bin/java /usr/lib/jvm/*/bin/java
    /Library/Java/JavaVirtualMachines/*/Contents/Home/bin/java)
  shopt -u nullglob
fi
perf_java=''
for candidate in "${candidates[@]}"; do
  [[ -x ${candidate} ]] || continue
  version="$("${candidate}" -version 2>&1)" || continue
  if [[ ${version} =~ version\ \"25([.\"-]) ]]; then
    perf_java="${candidate}"
    if command -v readlink >/dev/null && resolved="$(readlink -f "${perf_java}" 2>/dev/null)"; then perf_java=$resolved; fi
    break
  fi
done
[[ -n ${perf_java} && -x $(dirname "${perf_java}")/javac ]] || {
  echo 'JDK 25 was not found. Set JAVA_BIN=/path/to/jdk-25/bin/java.' >&2; exit 1;
}

env JAVA_HOME="$(cd "$(dirname "${perf_java}")/.." && pwd)" \
  "${repo_root}/gradlew" -p "${repo_root}" --console=plain -q :can-cache-performance-tests:jar
result="${RESULT_FILE:-${script_dir}/results/${profile}-$(date -u +%Y%m%dT%H%M%SZ)-$$.json}"
args=(--profile "${profile}" --result "${result}")
for mapping in TARGET_HOST:host TARGET_PORT:port PAYLOAD_SIZE:value-size WORKERS:workers \
  KEYS_PER_WORKER:keys READ_PERCENT:read-percent DURATION_SECONDS:duration WARMUP_SECONDS:warmup \
  TARGET_GB:target-gb TTL_SECONDS:ttl RECONNECT_EVERY:reconnect-every \
  CONNECT_TIMEOUT_MILLIS:connect-timeout-ms READ_TIMEOUT_MILLIS:read-timeout-ms; do
  variable=${mapping%%:*}
  option=${mapping#*:}
  [[ -z ${!variable:-} ]] || args+=("--${option}" "${!variable}")
done
if [[ -n ${CONNECTION_MODE:-} ]]; then
  case ${CONNECTION_MODE} in
    single) args+=(--reconnect-every 0) ;;
    separate) args+=(--reconnect-every 1) ;;
    *) echo 'CONNECTION_MODE must be single or separate.' >&2; exit 2 ;;
  esac
fi
exec "${perf_java}" -Xms64m -Xmx256m -jar \
  "${script_dir}/build/libs/can-cache-performance-test.jar" "${args[@]}" "$@"
