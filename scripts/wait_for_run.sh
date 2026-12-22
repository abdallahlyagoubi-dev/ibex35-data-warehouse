#!/usr/bin/env bash
# Waits for a DAG run to finish and prints each task's result.
#   scripts/wait_for_run.sh             the latest run
#   scripts/wait_for_run.sh RUN_ID      a specific run
set -euo pipefail

DAG=ibex35_daily
RUN_ID="${1:-}"
TIMEOUT="${TIMEOUT:-2700}"
AIRFLOW="${AIRFLOW:-docker compose exec -T airflow airflow}"
PORT="$(sed -n 's/^AIRFLOW_HOST_PORT=//p' .env 2>/dev/null || true)"

run_state() {  # prints "run_id state", or nothing if the run doesn't exist yet
  $AIRFLOW dags list-runs "$DAG" -o plain 2>/dev/null |
    awk -v dag="$DAG" -v id="$RUN_ID" '$1 == dag && (id == "" || $2 == id) {print $2, $3; exit}'
}

echo "Waiting for the pipeline run (follow it at http://localhost:${PORT:-8080})"
start=$SECONDS
while true; do
  read -r id state <<<"$(run_state || true)" || true
  case "${state:-}" in
    success|failed) break ;;
  esac
  if (( SECONDS - start > TIMEOUT )); then
    echo "Gave up after ${TIMEOUT}s; last state: ${state:-no run yet}" >&2
    exit 1
  fi
  sleep 5
done

$AIRFLOW tasks states-for-dag-run "$DAG" "$id" -o plain 2>/dev/null |
  awk -v dag="$DAG" '$1 == dag {  # manual runs leave the logical_date column empty
    if ($2 ~ /^[0-9]+-/) printf "  %-26s %s\n", $3, $4; else printf "  %-26s %s\n", $2, $3 }'
echo "Run $id: $state"
[[ "$state" == success ]]
