#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
APP_DIR="${REPO_ROOT}/can-cache-application"
TARGET_JAR="${APP_DIR}/build/quarkus-app/quarkus-run.jar"
GRADLEW="${REPO_ROOT}/gradlew"

cd "${REPO_ROOT}"

APP_JAVA="${JAVA_BIN:-${JAVA_HOME:+${JAVA_HOME}/bin/}java}"
if ! APP_JAVA="$(command -v -- "${APP_JAVA}")"; then
  echo '[run-prod] Java was not found. Set JAVA_BIN or JAVA_HOME to a JDK 25 installation.' >&2
  exit 1
fi
if ! APP_JAVA_SETTINGS="$("${APP_JAVA}" -XshowSettings:properties -version 2>&1)"; then
  echo "[run-prod] Could not run Java: ${APP_JAVA}" >&2
  exit 1
fi
APP_JAVA_MAJOR="$(sed -n 's/^[[:space:]]*java.specification.version = //p' <<< "${APP_JAVA_SETTINGS}")"
if [[ ! "${APP_JAVA_MAJOR}" =~ ^[0-9]+$ ]] || (( APP_JAVA_MAJOR < 25 )); then
  echo "[run-prod] Java 25 or newer is required; selected ${APP_JAVA} reports ${APP_JAVA_MAJOR:-an unknown version}. Set JAVA_BIN or JAVA_HOME." >&2
  exit 1
fi
APP_JAVA_HOME="$(sed -n 's/^[[:space:]]*java.home = //p' <<< "${APP_JAVA_SETTINGS}")"

if [[ ! -f "${TARGET_JAR}" ]]; then
  echo "[run-prod] Packaged runner not found; building it with tests skipped..." >&2
  env JAVA_HOME="${APP_JAVA_HOME}" "${GRADLEW}" :can-cache-application:build -x test >/dev/null
  echo "[run-prod] Build complete." >&2
fi

echo "[run-prod] Starting can-cache from ${TARGET_JAR}" >&2
exec "${APP_JAVA}" --enable-native-access=ALL-UNNAMED -jar "${TARGET_JAR}" "$@"
