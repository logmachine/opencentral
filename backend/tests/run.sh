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
cleanup() {
    for pid in "${app:-}" "${red:-}"; do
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
sed -E '/CREATE EXTENSION|gin_trgm_ops/d; /-- CRON JOBS/,$d' schema.sql | sql
if [[ ${2:-} == upgrade ]]; then
    cd "$tests/.."
    python tests/legacy.py seed
    sql -f migrations/001_ingestion.sql
    sql -f migrations/001_ingestion.sql
    python tests/legacy.py verify
    sql -f tests/plans.sql
fi
python -m uvicorn app:sio_app --host 127.0.0.1 --port 5040 --log-level warning &
app=$!
sleep 2
kill -0 "$red" "$app"
if [[ $# == 0 || ${2:-} == upgrade ]]; then
    python "$tests/check.py"
fi
if [[ ${2:-} != upgrade ]]; then python "$tests/bench.py"; fi
