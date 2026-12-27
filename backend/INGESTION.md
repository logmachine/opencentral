# Log delivery and capacity

## What a successful request means

HTTP and Socket.IO validate the same fields and identify the writer from authentication.
Both return the committed PostgreSQL ID. Socket.IO keeps the legacy status `queued` and
also sets `persisted: true`. Success confirms storage. A browser can disconnect or a
broadcast can fail after commit. Refresh room history to recover stored events.

Send an optional JSON object or array in `context`. Include only information appropriate
for everyone with room access. To retry safely, reuse the same event body and HTTP
`Idempotency-Key` or Socket.IO `data.request_key` (1–200 characters). The header takes
precedence. The same room, authenticated username and key identify one stored event
across workers and transports. Replays return its ID without a second broadcast.
Changing the level, timestamp, module, message or context returns 409. Keys remain
effective until their row is deleted, including by room clearing or retention cleanup.
Unkeyed events always create independent rows.

## Upgrade

Use Python 3.11+ and install backend/requirements.txt. Install frontend dependencies and
rebuild the Vue bundle. Fresh installs use psql to load schema.sql and both relative
migration files. Keep the migrations directory with the schema.

Back up the database and stop old writers before upgrading. Run the following from
backend as the database owner with cron scheduling privileges. Skip the first command
if migration 001 was already installed.

```sh
psql -X "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/001_ingestion.sql
psql -X "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/002_delivery.sql
```

Migration 001 moves hashes out of users.data, consolidates room timestamp updates and
indexes expiry. Grant the application role SELECT, INSERT, UPDATE and DELETE on api_keys
if separate. Verify cron.job under the original job owner. Cleanup handles up to 10,000
expired rows per minute with pg_cron. Otherwise schedule cleanup_expired_logs() externally.
Existing expiry dates are unchanged. New writes default to 365 days.

Migration 002 adds context, request_key and the unique index for replay detection.
Allow time for table locks and index construction. The application needs USAGE on
logs_id_seq. Verify authentication, a private-room write, key replay and history before
reopening traffic. Restore matching database and code backups together for a full rollback.

## Throughput and overload

| Setting | Default | Purpose |
| --- | ---: | --- |
| LOG_POOL_MIN | 2 | Initial PostgreSQL connections per worker |
| LOG_POOL_MAX | 8 | Ingestion connections per worker |
| LOG_BATCH | 50 | Maximum records per insert |
| LOG_FLUSH_MS | 0 | Optional wait in milliseconds for subsequent partial batches |
| LOG_PENDING | 4096 | Pending records per worker, including active batches |
| LOG_EVENT_BYTES | 262144 | Maximum serialized event size |
| LOG_PENDING_BYTES | 33554432 | Worker budget for serialized pending events |
| LOG_WORKERS | 1 | Installer setting for independent API processes |

The first write on an idle stream runs immediately. By default each subsequent insert
uses up to 50 records already waiting. A positive flush delay can trade latency for
fuller batches. See [performance measurements](PERFORMANCE.md) for the comparison.

Each worker drains a FIFO per room, credential and severity class. Unknown levels share
one class. The database assigns IDs and history uses descending ID order. Independent
streams, including different levels, may commit or arrive out of send order. This allows
INFO to progress during blocked WARNING writes. A single room and severity pair can use
one quarter of the pending count, one severity across rooms one third, and one room half.
The room byte budget is half the worker budget or one maximum event, whichever is larger.
Limits cover serialized data. Allow additional memory for Python objects, client connections
and pending network traffic.

An oversized event returns 413. Admission pressure returns 429 (HTTP Retry-After is one
second). The database statement timeout is five seconds and queue plus persistence has
a ten-second budget per batch. Timeouts can return 503. Use backoff with jitter and
stable keys if delivery is uncertain. The worker attempts ordered broadcasts with a
three-second budget per batch, counts failures and returns committed IDs even if a
broadcast fails. Graceful shutdown stops new admissions and drains queued requests.
The in-memory buffer is volatile during a hard crash. There is no early success response.

## Multiple workers

Set LOG_WORKERS in the installer environment (1–16). Each listener runs a single
Uvicorn process on loopback starting at port 5040. The installer configures Nginx
round-robin HTTP routing and source-IP affinity for Socket.IO polling and upgrades.
Keep this affinity on any additional proxy tier. A shared upstream IP can concentrate
clients on one listener. Use a shared PostgreSQL database and REDIS_URL across workers.
Budget LOG_POOL_MAX times the worker count plus synchronous queries and admin headroom.

Redis stores presence separately for each socket and combines tabs by username. Workers
renew every 20 seconds and entries expire after 60 seconds on the next presence sweep.
Allow for stale entries until that sweep if a worker dies.

An authenticated admin can read GET /api/ingestion/metrics for the responding worker.
Sample all listeners individually. Counters reset at restart. Watch pending counts and
bytes, rejections, failures, pool waits, event-loop lag and broadcast failures. Multiple
saturated classes, common locks or failing dependencies can still delay delivery.

## Viewer

The dashboard groups incoming logs every 50 ms, deduplicates by ID and keeps the latest
2,000 rows in memory. It renders a virtual window of cards and exposes structured context
on demand. Search filters apply to loaded rows. Reconnecting joins the room before
retrieving the latest 100 rows. Older logs switches to a historical page and pauses
live updates until Return to live is selected.

For API history use include_total=false to avoid a full count. Pass the response's
next_cursor as before_id to retrieve the next older page. A null cursor means the end.
The existing page parameter is available without a cursor. Recent history is ordered by
server ID instead of client-supplied time, so an event with an older timestamp still appears.

## Verification

Use a disposable Linux environment with the PostgreSQL utilities and redis-server on
PATH. Run as a non-root user with loopback ports 55439, 56381 and 5040 through 5043 available.
The runner starts temporary services with trust authentication. Only run the helpers via
the runner. The default schema omits extensions, the trigram index and cron. Set TRGM=1
to include the message index when pg_trgm is available.

```sh
python -m pip install -r backend/requirements.txt aiohttp psutil playwright
git worktree add --detach ../central-original 89d12e3
git worktree add --detach ../central-phase2 b7b7da5
bash backend/tests/run.sh
bash backend/tests/run.sh ../central-original/backend upgrade
bash backend/tests/run.sh backend pressure
TRGM=1 bash backend/tests/run.sh backend role
bash backend/tests/run.sh backend workers
(cd frontend && npm install && VITE_API_URL=http://127.0.0.1:5040/api npm run build)
CHROMIUM=/usr/bin/chromium bash backend/tests/run.sh backend dashboard
TRGM=1 RATES="100 500 1000 2000 5000" bash backend/tests/run.sh ../central-phase2/backend load
TRGM=1 RATES="100 500 1000 2000 5000" bash backend/tests/run.sh backend load
TRGM=1 bash backend/tests/run.sh backend scale
LOG_FLUSH_MS=5 RATES=1000 DURATION=1800 bash backend/tests/run.sh backend load
```

The scale test uses four independent client processes, each targeting a different worker and room at 1,250 events per second. All workers share PostgreSQL and Redis.

See the [100-room one-hour regression](PERFORMANCE.md#one-hour-with-100-simultaneous-rooms) for the workload, timings and reproduction command.
