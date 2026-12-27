# OpenCentral performance checks

## Method

All traffic stayed on loopback. The server ran Python 3.12, PostgreSQL 16.2 and Redis 6.2.14.
The paced tests used the PostgreSQL trigram search index. The portable schema omitted
pg_cron, vector and uuid-ossp. There was no hosted email service.

For each target rate, one client sent 99 WARNING events followed by one INFO repeatedly
for 60 seconds. A separate Socket.IO WebSocket listener measured arrival. The client
allowed 256 requests in flight and skipped scheduled sends when full or out of time.
There were no retries. The test compared the set of sequence numbers encoded in the
messages across acknowledgments, PostgreSQL and the listener, checking levels on receipt.
Times start at the client send and end at listener receipt, excluding unsent work and
browser rendering. The comparison used separate runs on shared hardware while a separate
endurance workload was active. These measurements apply to this local environment.

## One worker, one room

Each row compares two 60-second runs. Phase 2 is commit b7b7da5. All transmitted
events were acknowledged, stored and received exactly once in the tested rooms.

| Target/s | Phase 2 delivered/s | Updated delivered/s | Updated stored | Skipped by sender | Phase 2 p95 ms | Updated p95 ms | Phase 2 INFO p95 ms | Updated INFO p95 ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 100.0 | 100.0 | 6,000 | 0 | 5 | 4 | 3 | 3 |
| 500 | 500.0 | 500.0 | 30,000 | 0 | 2 | 3 | 2 | 2 |
| 1,000 | 1,000.0 | 1,000.0 | 60,000 | 0 | 5 | 9 | 4 | 3 |
| 2,000 | 1,451.9 | 1,865.0 | 112,036 | 7,964 | 205 | 172 | 196 | 4 |
| 5,000 | 1,349.4 | 1,849.6 | 111,157 | 188,843 | 215 | 175 | 211 | 4 |

The default uses queued records without deliberately waiting to fill batches. The earlier
fixed 5 ms timer reached 8 ms p95 at 500/s and 13 ms at 1,000/s. It reached 2,021.5/s
at the 5,000/s target. These single runs are sensitive to scheduling and competing load.

| Target/s | Updated p50 ms | p99 ms | INFO p99 ms | API CPU, % of one core | Worker RSS at end, MiB | Peak waiting locks sampled |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 2 | 40 | 25 | 16.0 | 72.4 | 0 |
| 500 | 1 | 10 | 4 | 49.7 | 72.7 | 0 |
| 1,000 | 2 | 41 | 7 | 79.6 | 73.1 | 0 |
| 2,000 | 111 | 201 | 11 | 88.0 | 74.1 | 0 |
| 5,000 | 135 | 214 | 9 | 87.9 | 74.1 | 0 |

The worker reported up to 56.99 ms of event loop lag across the five tests.
Lock sampling every 250 ms can miss short waits. The saturation runs did not meet their
target rates. The sender's concurrency ceiling limits what can be inferred about server capacity.

## Four workers and four rooms

Four senders each targeted 1,250/s for one minute against distinct listeners, with shared
PostgreSQL and Redis. The four clients sent directly to their assigned ports. This is a
multi-room workload and does not establish single-room throughput.

| Worker | Sent and stored | Skipped | Delivered/s | p95 ms | INFO p95 ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 5040 | 68,448 | 6,552 | 1,139.1 | 285 | 8 |
| 5041 | 68,821 | 6,179 | 1,145.6 | 281 | 8 |
| 5042 | 69,755 | 5,245 | 1,161.0 | 270 | 8 |
| 5043 | 70,239 | 4,761 | 1,170.3 | 271 | 9 |

The four workers stored 277,263 events. Their measured rates summed to
4,616.0/s. Separate Nginx checks exercised direct WebSocket,
sticky polling and polling upgrades against two local processes. No production deployment was performed.

## Endurance

The 30-minute soak used an earlier build of the batch writer with a 5 ms timer and
the portable schema without the trigram index. It overlapped other tests. It measures
long-running behavior of that build. The shorter indexed trials used the final timer setting.

- Target of 1,000/s across 1,800,000 scheduled slots.
- 1,799,789 sent, acknowledged, stored and received. The sender skipped 211 slots.
- Overall p50, p95 and p99 were 7, 13 and 40 ms. INFO p95 was 10 ms.
- Worker RSS went from 71.1 to 71.7 MiB. This samples the API process only.

## Regression coverage

- PostgreSQL deliberately blocked WARNING or ERROR inserts. INFO reached the viewer before release.
- A saturated room rejected further WARNING writes via HTTP and Socket.IO while a second
  room accepted WARNING and INFO. Draining completed three batches in order including
  one client that cancelled.
- Two workers shared room presence. Duplicate keys returned one ID and one broadcast
  across HTTP and Socket.IO. Changed content returned 409. Context survived retrieval.
- Chromium loaded older records, filtered and inspected context, closed the WebSocket,
  recovered history and received fresh records. Nine cards were mounted for 2,000 buffered
  entries in the tested viewport.

See [the ingestion guide](INGESTION.md) for commands and deployment settings.

## One hour with 100 simultaneous rooms

**All 3,600,000 events matched across senders, listeners and PostgreSQL.** Every
room had 36,000 acknowledgments, 36,000 live deliveries and 36,000 stored rows.
There were no missing sequence numbers, duplicate deliveries, wrong-room messages,
payload mismatches, rejected sends or unexpected disconnects.
[Per-room results](tests/rooms-7070d1b.csv) include latency percentiles and ID checks.

The run lasted 3,600 seconds on commit 7070d1b, from 01:02:15 to 02:02:15 EAT on
28 December 2026. It used four Uvicorn workers, PostgreSQL 16.2 with the trigram index,
Redis 6.2.14, one synthetic owner per private room and 200 Socket.IO WebSocket connections
on loopback. Each listener connected to a different worker from its sender. All rooms
sent together every 100 ms, giving 10 events/s per room and 1,000/s overall.
Severity rotated each round. There were no retries or scheduled skips.

| Level | Events | Median | p95 | p99 |
| --- | ---: | ---: | ---: | ---: |
| INFO | 900,000 | 27 ms | 50 ms | 82 ms |
| WARNING | 900,000 | 27 ms | 50 ms | 83 ms |
| ERROR | 900,000 | 27 ms | 51 ms | 82 ms |
| SUCCESS | 900,000 | 27 ms | 50 ms | 82 ms |
| All | 3,600,000 | 27 ms | 50 ms | 82 ms |

The p95 per room ranged from 41 to 56 ms. Worker RSS sampled once per minute
ranged from 74.4 to 76.5 MiB per process and ended between 74.9 and 75.3 MiB.
The sender ran more than 100 ms late on two of 36,000 rounds, with a maximum
scheduling delay of 216 ms. Latency starts immediately before the sender calls
Socket.IO and ends at the observer callback. It excludes scheduling delay, browser
rendering, network distance and hosted email notifications.

### Latency investigation

Two one-minute windows stood out. In minutes 9 and 39, p99 reached 492 ms and
216 ms respectively. The following minutes measured 115 ms and 112 ms. Neither
window included a PostgreSQL checkpoint completion. This timing alone cannot
rule out database or host contention. The first run recorded end-to-end times
and lacked the detail needed to assign the delay to a specific component.

The review found no sustained backlog or delivery regression. Keep the current
production defaults. The repeatable runner now records database write and Socket.IO
emit timings by worker, plus scheduler lag and listener latency. On recurrence,
compare these windows before changing pool capacity or broadcast behavior.
Database timing starts after pool acquisition and includes the access query.
Emit timing covers the server call and excludes downstream listener processing.
The measurements overlap, so their percentiles should not be added together.

### Reproduction

Use the isolated environment and dependencies in [the ingestion guide](INGESTION.md).
Allow several GiB of writable space for the temporary PostgreSQL cluster. The
runner creates and removes the local database. Select a disk-backed TMPDIR when
the system temporary directory has limited space.

```sh
TRGM=1 DURATION=3600 bash backend/tests/run.sh backend rooms
```

Use DURATION=120 for a shorter instrumentation check. An interval line reports
listener and scheduler p50, p95 and p99 in milliseconds. A stages line reports
write and emit timings per worker. The runner checks each sequence by database ID
and exits unsuccessfully on a missing or duplicate event or any room error.

The separate two-minute check reconciled all 120,000 events. Its listener p95 was
51 ms. In the first minute each worker recorded 9 ms p95 for writes and 3 ms p95 for
emits. The test initially omitted the final timing window during process shutdown.
Moving the final report to ASGI lifespan shutdown fixed this. A short rerun verified
all four final timing reports and reconciled 12,000 more events.
