#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 4 ]]; then
  printf 'Usage: %s <run-name> <ingest|cache|bypass> <requests-per-second> <duration-seconds>\n' "$0" >&2
  exit 2
fi
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$root"
run_name=$1
export TEST_MODE=$2 REQUEST_RATE=$3 DURATION_SECONDS=$4
export K6_NO_COLOR=true K6_NO_USAGE_REPORT=true
mkdir -p evidence/logs
start=$(date -u '+%Y-%m-%dT%H:%M:%SZ')
printf '%s %s start\n' "$start" "$run_name" | tee -a evidence/logs/test-windows.log
set +e
"${K6_BINARY:-k6}" run --quiet --summary-export "evidence/logs/${run_name}.json" load/k6.js 2>&1 | tee "evidence/logs/${run_name}.log"
exit_code=${PIPESTATUS[0]}
set -e
end=$(date -u '+%Y-%m-%dT%H:%M:%SZ')
printf '%s %s end exit=%s\n' "$end" "$run_name" "$exit_code" | tee -a evidence/logs/test-windows.log
exit "$exit_code"
