"""Shared HTTP and Socket.IO persistence path."""

import asyncio
import logging
import os
from collections import Counter, deque
from time import monotonic

from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

metrics = logging.getLogger("uvicorn.error")
LEVELS = frozenset("DEBUG INFO SUCCESS NOTICE WARNING ERROR CRITICAL ALERT EMERGENCY".split())


class Busy(Exception):
    pass


class Oversized(Exception):
    pass


class Conflict(Exception):
    pass


class InvalidCredential(Exception):
    pass


class Ingestion:
    def __init__(self, db):
        self.db = db
        size = int(os.getenv("LOG_POOL_MAX", "8"))
        minimum = int(os.getenv("LOG_POOL_MIN", "2"))
        if not 1 <= minimum <= size or size < 2:
            raise ValueError("Require 1 <= LOG_POOL_MIN <= LOG_POOL_MAX and at least two slots")
        self.pool = AsyncConnectionPool(
            db.db_url,
            min_size=minimum,
            max_size=size,
            open=False,
            kwargs={"autocommit": True, "row_factory": dict_row, "options": "-c statement_timeout=5000"},
        )
        # Gate before acquiring connections. Unknown labels share one bounded class.
        self.lanes = {name: asyncio.Semaphore(size - 1) for name in LEVELS | {"OTHER"}}

        self.limit = int(os.getenv("LOG_PENDING", "4096"))
        self.max_event_bytes = int(os.getenv("LOG_EVENT_BYTES", "262144"))
        self.max_bytes = int(os.getenv("LOG_PENDING_BYTES", "33554432"))
        self.pending_bytes = 0
        if not 1 <= self.max_event_bytes <= self.max_bytes:
            raise ValueError("Require 1 <= LOG_EVENT_BYTES <= LOG_PENDING_BYTES")
        self.batch = int(os.getenv("LOG_BATCH", "50"))
        self.delay = float(os.getenv("LOG_FLUSH_MS", "0")) / 1000
        if self.limit < 8 or not 1 <= self.batch <= 500 or not 0 <= self.delay <= 1:
            raise ValueError("Invalid pending, batch or flush setting")
        self.streams = {}
        self.tasks = set()
        self.by_room = Counter()
        self.by_lane = Counter()
        self.by_pair = Counter()
        self.room_bytes = Counter()
        self.room_slots = {}
        self.room_lanes = {}
        self.size = size
        self.pending = 0
        self.stats = Counter()
        self.closing = False

    def snapshot(self):
        return dict(
            self.stats,
            pending=self.pending,
            pending_bytes=self.pending_bytes,
            streams=len(self.streams),
            pool=self.pool.get_stats(),
            pending_by_level=dict(self.by_lane),
        )

    async def drain(self):
        self.closing = True
        if self.tasks:
            await asyncio.gather(*list(self.tasks))

    async def submit(self, room, username, event, key_hash, sid, publish, size):
        level = event["level"].strip().upper()
        lane = level if level in LEVELS else "OTHER"
        pair = (room, lane)
        if (
            self.closing
            or self.pending >= self.limit
            or self.pending_bytes + size > self.max_bytes
            or self.room_bytes[room] + size > max(self.max_event_bytes, self.max_bytes // 2)
            or self.by_room[room] >= self.limit // 2
            or self.by_lane[lane] >= self.limit // 3
            or self.by_pair[pair] >= self.limit // 4
        ):
            self.stats["rejected"] += 1
            raise Busy
        self.pending += 1
        self.pending_bytes += size
        self.by_pair[pair] += 1
        self.room_bytes[room] += size
        self.by_room[room] += 1
        self.by_lane[lane] += 1
        if room not in self.room_slots:
            self.room_slots[room] = asyncio.Semaphore(max(2, self.size - 1))
            self.room_lanes[room] = {}
        if lane not in self.room_lanes[room]:
            self.room_lanes[room][lane] = asyncio.Semaphore(max(1, self.size - 2))
        stream = room, username, key_hash, lane
        future = asyncio.get_running_loop().create_future()
        if stream not in self.streams:
            self.streams[stream] = deque()
            task = asyncio.create_task(self._consume(stream, publish))
            self.tasks.add(task)
            task.add_done_callback(self.tasks.discard)
        self.streams[stream].append((event, sid, future, monotonic(), size))
        return await future

    async def _consume(self, stream, publish):
        room, username, key_hash, lane = stream
        queue = self.streams[stream]
        # An idle stream should not pay the coalescing delay. When more work
        # arrives during a write, allow a partial batch to fill behind it.
        first = True
        while queue:
            if not first and len(queue) < self.batch:
                await asyncio.sleep(max(0, self.delay - (monotonic() - queue[0][3])))
            first = False
            items = [queue.popleft() for _ in range(min(len(queue), self.batch))]
            try:
                remaining = 10 - (monotonic() - items[0][3])
                if remaining <= 0:
                    raise TimeoutError
                async with asyncio.timeout(remaining):
                    async with (
                        self.room_lanes[room][lane],
                        self.lanes[lane],
                        self.room_slots[room],
                        self.pool.connection() as conn,
                    ):
                        acquired = monotonic()
                        results = await self._write(conn, room, username, key_hash, items)
                metrics.debug(
                    "batch=%d wait_ms=%.2f db_ms=%.2f",
                    len(items),
                    (acquired - items[0][3]) * 1000,
                    (monotonic() - acquired) * 1000,
                )
                self.stats["batches"] += 1
                deadline = monotonic() + 3
                for (_, sid, future, _, _), (row, fresh) in zip(items, results, strict=True):
                    if isinstance(row, Exception):
                        if not future.done():
                            future.set_exception(row)
                        continue
                    if fresh:
                        self.stats["stored"] += 1
                        try:
                            if monotonic() >= deadline:
                                self.stats["broadcast_failures"] += 1
                                if not future.done():
                                    future.set_result(row["id"])
                                continue
                            async with asyncio.timeout(deadline - monotonic()):
                                await publish(room, row, sid)
                        except Exception:
                            self.stats["broadcast_failures"] += 1
                            metrics.exception("Broadcast failed for persisted id=%s", row["id"])
                    else:
                        self.stats["duplicates"] += 1
                    if not future.done():
                        future.set_result(row["id"])
            except Exception as exc:
                self.stats["failed"] += len(items)
                for _, _, future, _, _ in items:
                    if not future.done():
                        future.set_exception(exc)
            finally:
                self.pending -= len(items)
                size = sum(item[4] for item in items)
                self.pending_bytes -= size
                self.room_bytes[room] -= size
                self.by_pair[room, lane] -= len(items)
                if not self.by_pair[room, lane]:
                    del self.by_pair[room, lane]
                self.by_lane[lane] -= len(items)
                self.by_room[room] -= len(items)
                if not self.by_room[room]:
                    del (
                        self.by_room[room],
                        self.room_bytes[room],
                        self.room_slots[room],
                        self.room_lanes[room],
                    )
        del self.streams[stream]

    async def _write(self, conn, room, username, key_hash, items):
        if username is None and key_hash:
            cur = await conn.execute(self.db.LOOKUP_KEY, (key_hash,))
            principal = await cur.fetchone()
            if not principal:
                raise InvalidCredential
            username = principal["username"]
            key_hash = None
        cur = await conn.execute(
            """
            SELECT r.owner_type,r.owner_id,r.shared_with,o.members,
                   u.data->>'type' AS user_type,u.data->>'avatar_url' AS avatar
            FROM rooms r JOIN users u ON u.username=%s
            LEFT JOIN organisations o ON r.owner_type='org' AND o.name=r.owner_id
            WHERE r.room=%s AND (%s::text IS NULL OR EXISTS (
                SELECT 1 FROM api_keys WHERE key_hash=%s AND username=u.username))
        """,
            (username, room, key_hash, key_hash),
        )
        access = await cur.fetchone()
        if not access or not self.db.has_access(access, username, True):
            raise PermissionError("No write access to room")
        # Preassign IDs so RETURNING order and gaps from concurrent writers do not matter.
        events = [item[0] for item in items]
        cur = await conn.execute(
            """
            WITH input AS MATERIALIZED (
                SELECT nextval('logs_id_seq') AS id, value AS e, ordinality AS n
                FROM jsonb_array_elements(%s) WITH ORDINALITY
            ), inserted AS (
                INSERT INTO logs(id, room, username, avatar_url, level, module, message,
                                 timestamp, context, request_key, size_bytes)
                SELECT id,%s,%s,%s,e->>'level',e->>'module',e->>'message',
                       (e->>'timestamp')::timestamptz,e->'context',e->>'request_key',
                       octet_length(e::text) FROM input ORDER BY n
                ON CONFLICT (room,username,request_key) WHERE request_key IS NOT NULL
                DO NOTHING RETURNING id,username,avatar_url,level,module,message,
                                     timestamp::text,context
            )
            SELECT n,inserted.* FROM inserted JOIN input USING(id)
        """,
            (Jsonb(events), room, username, access["avatar"]),
        )
        rows = {}
        for row in await cur.fetchall():
            rows[row.pop("n") - 1] = row
        results = []
        for i, event in enumerate(events):
            if i in rows:
                results.append((rows[i], True))
                continue
            # A new statement sees the winner of a concurrent unique-index race.
            cur = await conn.execute(
                """
                SELECT id, (level,module,message,timestamp,context) =
                    (%s,%s,%s,%s::timestamptz,%s) AS same
                FROM logs WHERE room=%s AND username=%s AND request_key=%s
            """,
                (
                    event["level"],
                    event["module"],
                    event["message"],
                    event["timestamp"],
                    Jsonb(event["context"]),
                    room,
                    username,
                    event["request_key"],
                ),
            )
            previous = await cur.fetchone()
            results.append((previous if previous and previous["same"] else Conflict(), False))
        return results
