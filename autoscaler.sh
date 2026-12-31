#!/usr/bin/env bash
set -euo pipefail

PROMETHEUS_URL="${PROMETHEUS_URL:-http://localhost:9090/api/v1/query}"
QUERY='sum(lb_active_connections{backend=""})'
MIN_REPLICAS=2
MAX_REPLICAS=8
CONNS_PER_REPLICA=150
INTERVAL_SECONDS=5

while true; do
    RESPONSE="$(curl -sfG --max-time 4 --data-urlencode "query=${QUERY}" "${PROMETHEUS_URL}" || true)"
    RAW_ACTIVE=""
    if [[ -n "${RESPONSE}" ]]; then
        RAW_ACTIVE="$(printf '%s' "${RESPONSE}" | jq -r '.data.result[0].value[1] // "0"' 2>/dev/null || echo "0")"
    fi

    if [[ -z "${RAW_ACTIVE}" || "${RAW_ACTIVE}" == "null" ]]; then
        RAW_ACTIVE="0"
    fi

    DESIRED="$(printf '%s' "${RAW_ACTIVE}" | jq -Rr '((try tonumber catch 0) / 150) | ceil' 2>/dev/null || echo "0")"
    if [[ -z "${DESIRED}" || "${DESIRED}" == "null" || ! "${DESIRED}" =~ ^-?[0-9]+$ ]]; then
        DESIRED=0
    fi

    if (( DESIRED < MIN_REPLICAS )); then
        DESIRED="${MIN_REPLICAS}"
    elif (( DESIRED > MAX_REPLICAS )); then
        DESIRED="${MAX_REPLICAS}"
    fi

    echo "$(date -Iseconds) active_connections=${RAW_ACTIVE} desired_replicas=${DESIRED}"
    docker compose up -d --no-recreate --scale "backend=${DESIRED}"
    sleep "${INTERVAL_SECONDS}"
done
