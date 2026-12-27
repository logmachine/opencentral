# Ingestion

HTTP and Socket.IO validate the same fields, use the authenticated username for ownership
and return the stored log ID. Socket.IO preserves the existing queued status for old clients
and adds persisted=true on success. A broadcast can fail after commit. A missing acknowledgment
does not guarantee a missing write. There is no new retry or deduplication policy.

## Deployment

Use Python 3.11+ and install backend/requirements.txt. For a fresh database the installer uses
psql to load schema.sql and its relative migration. Keep the migrations directory alongside it.

For an upgrade, back up the database, stop old writers, install the new dependencies and run
the following from backend as the database owner with cron scheduling privileges.

```sh
psql -X "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/001_ingestion.sql
```

Grant the application role SELECT, INSERT, UPDATE and DELETE on api_keys if it is a separate role.
Check cron.job for the retention schedule using the original job owner. A job registered by another
role may need to be retired. The migration moves hashes out of users.data, recreates the room
trigger and builds an expiry index. Plan for table locks and index build time. Before reopening
traffic verify key authentication and a private-room write and read. Roll back with the matching
database backup and old code together. Old binaries cannot read the new key table.

Default retention remains 365 days for application writes. Existing expiry dates are unchanged.
With pg_cron installed, cleanup handles up to 10,000 expired records per minute. Monitor the expired
backlog and adjust capacity if needed. Without pg_cron schedule cleanup_expired_logs() externally.

## Concurrency

Each process has an async ingestion pool (LOG_POOL_MIN=2, LOG_POOL_MAX=8).
Allow capacity for existing synchronous admin and history queries too. Each recognized severity
can occupy at most max minus one ingestion connections. Other names share one class.
A single blocked severity therefore leaves room for another. Several busy classes together,
a shared database lock, Redis or slow consumers can still cause delays. Delivery may cross
severity boundaries out of send order. Use IDs for identity. Room activity timestamps have
one-second granularity. Debug logging records admission wait, database and emit durations.
History still includes exact counts by default. The viewer explicitly skips them.

## Reproducing the comparison

Use an isolated Linux host with initdb, pg_ctl, psql and redis-server on PATH and ports
55439, 56381 and 5040 available. Run as a non-root user. The test runner starts disposable
loopback services using trust authentication and creates test-only triggers. Do not point
the individual Python helpers at a deployed instance. From the repository root run

```sh
python -m pip install -r backend/requirements.txt aiohttp
git worktree add --detach ../central-before 89d12e3
bash backend/tests/run.sh ../central-before/backend
bash backend/tests/run.sh backend
bash backend/tests/run.sh
bash backend/tests/run.sh ../central-before/backend upgrade
```

The first two commands after worktree creation run identical benchmarks. The third adds the
blocked-write and auth checks. The last tests migrating twice, expiry batches, query plans and
legacy key authentication. The portable schema omits extensions, the trigram index and cron jobs.
Test these separately in staging.

Each trial sends 2,970 WARNING and 30 INFO events in one room using Socket.IO over WebSocket.
Every hundredth event is INFO. The sender allows 100 calls in flight without pacing.
Latency starts when a send slot opens and ends at a second Socket.IO client, before browser
rendering. Throughput includes acknowledgments and listener delivery. The script checks all
message and severity pairs against PostgreSQL and the listener. Three trials use separate rooms.

## Local results

PostgreSQL 16.2, Redis 6.2.14, Python 3.12 and one Uvicorn worker. Each row represents
3,000 stored events and 3,000 matching listener deliveries, with zero duplicates.

| Version | Events/s | Listener p95 ms | INFO p95 ms |
| --- | ---: | ---: | ---: |
| 89d12e3 trial 1 | 996.4 | 110.1 | 114.3 |
| 89d12e3 trial 2 | 926.6 | 139.3 | 138.7 |
| 89d12e3 trial 3 | 1005.1 | 110.7 | 111.2 |
| Updated trial 1 | 1508.5 | 74.1 | 80.8 |
| Updated trial 2 | 1670.9 | 67.0 | 69.5 |
| Updated trial 3 | 1521.2 | 69.6 | 69.2 |

In separate trials a test-only database trigger held WARNING or ERROR inserts.
With seven active writes waiting on the lock and thirteen more outstanding, an INFO
event reached a second client before the lock was released in both cases. This measures
the public backend without any hosted email processing.
