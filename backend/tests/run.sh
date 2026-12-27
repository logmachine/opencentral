#!/usr/bin/env bash
# Run an isolated local comparison. Optional argument is a baseline backend directory.
set -euo pipefail
tests=$(cd "$(dirname "$0")" && pwd)
target=$(cd "${1:-$tests/..}" && pwd)
export DATABASE_URL=postgresql://127.0.0.1:55439/postgres REDIS_URL=redis://127.0.0.1:56381
export SERVER_DOMAIN=http://127.0.0.1:5040 GROQ_API_KEY=dummy LOG_POOL_MIN=2 LOG_POOL_MAX=8
export NO_PROXY=127.0.0.1,localhost
unset ALL_PROXY all_proxy
tmp=$(mktemp -d)
extra=()
cleanup() {
    for pid in "${extra[@]}" "${second:-}" "${app:-}" "${red:-}"; do
        if [[ -n "$pid" ]]; then
            kill "$pid" 2>/dev/null || true
            wait "$pid" || true
        fi
    done
    if [[ -f "$tmp/db/postmaster.pid" ]]; then pg_ctl -D "$tmp/db" stop; fi
    rm -rf "$tmp"
}
trap cleanup EXIT
initdb -A trust -D "$tmp/db" >/dev/null
pg_ctl -D "$tmp/db" -l "$tmp/postgres.log" -o "-c unix_socket_directories='' -p 55439" start
redis-server --dir "$tmp" --bind 127.0.0.1 --port 56381 --save "" >"$tmp/redis.log" 2>&1 &
red=$!
cd "$target"
sql() { psql -X "$DATABASE_URL" -q -v ON_ERROR_STOP=1 "$@"; }
# Portable subset for PostgreSQL builds without cron, vector or trigram extensions.
if [[ ${TRGM:-0} == 1 ]]; then
    sed -E '/CREATE EXTENSION/ { /pg_trgm/!d; }; /-- CRON JOBS/,$d' schema.sql | sql
else
    sed -E '/CREATE EXTENSION|gin_trgm_ops/d; /-- CRON JOBS/,$d' schema.sql | sql
fi
if [[ ${2:-} == upgrade ]]; then
    cd "$tests/.."
    python tests/legacy.py seed
    sql -f migrations/001_ingestion.sql
    sql -f migrations/001_ingestion.sql
    sql -f migrations/002_delivery.sql
    sql -f migrations/002_delivery.sql
    python tests/legacy.py verify
    sql -f tests/plans.sql
fi
if [[ ${2:-} == pressure ]]; then export LOG_PENDING=32; fi
if [[ ${2:-} == role ]]; then
    sql <<'SQL'
CREATE ROLE central_test LOGIN;
ALTER TABLE users OWNER TO central_test;
ALTER TABLE organisations OWNER TO central_test;
ALTER TABLE rooms OWNER TO central_test;
ALTER TABLE logs OWNER TO central_test;
ALTER TABLE api_keys OWNER TO central_test;
SQL
    fixture_url="$DATABASE_URL"
    export DATABASE_URL=postgresql://central_test@127.0.0.1:55439/postgres
fi
entry=app:sio_app
if [[ ${2:-} == rooms ]]; then entry=room_server:sio_app; fi
if [[ ${2:-} == dashboard ]]; then entry=ui_server:sio_app; fi
python -m uvicorn "$entry" --app-dir "$tests" --host 127.0.0.1 --port 5040 --log-level warning &
app=$!
if [[ ${2:-} == workers ]]; then
    python -m uvicorn app:sio_app --host 127.0.0.1 --port 5041 --log-level warning &
    second=$!
fi
if [[ ${2:-} == scale || ${2:-} == rooms ]]; then
    for port in 5041 5042 5043; do
        python -m uvicorn "$entry" --app-dir "$tests" --host 127.0.0.1 --port "$port" --log-level warning &
        extra+=("$!")
    done
    sleep 4
    if [[ ${2:-} == rooms ]]; then
        kill -0 "$red" "$app" "${extra[@]}"
        python -u "$tests/rooms.py" "$app" "${extra[@]}"
        exit
    fi
    clients=()
    port=5040
    for worker in "$app" "${extra[@]}"; do
        kill -0 "$worker"
        LOAD_PORT=$port APP_PID=$worker RATES=1250 python "$tests/load.py" &
        clients+=("$!")
        port=$((port+1))
    done
    result=0
    for client in "${clients[@]}"; do wait "$client" || result=1; done
    exit "$result"
fi
sleep 2
kill -0 "$red" "$app"
if [[ ${2:-} == workers ]]; then python "$tests/workers.py"; exit; fi
if [[ ${2:-} == pressure ]]; then python "$tests/pressure.py"; exit; fi
if [[ ${2:-} == dashboard ]]; then python "$tests/dashboard.py"; exit; fi
if [[ ${2:-} == load ]]; then APP_PID=$app python "$tests/load.py"; exit; fi
if [[ $# == 0 || ${2:-} == upgrade || ${2:-} == role ]]; then
    DATABASE_URL="${fixture_url:-$DATABASE_URL}" python "$tests/check.py"
    PYTHONPATH="$PWD" python "$tests/drain.py"
fi
if [[ ${2:-} != upgrade ]]; then python "$tests/bench.py"; fi
