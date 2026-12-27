"""Shared HTTP and Socket.IO persistence path."""
import asyncio
import logging
import os
from time import monotonic

from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

metrics = logging.getLogger("uvicorn.error")
LEVELS = frozenset("DEBUG INFO SUCCESS NOTICE WARNING ERROR CRITICAL ALERT EMERGENCY".split())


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
            db.db_url, min_size=minimum, max_size=size, open=False,
            kwargs={"autocommit": True, "row_factory": dict_row,
                    "options": "-c statement_timeout=5000"},
        )
        # Gate before acquiring connections. Unknown labels share one bounded class.
        self.lanes = {name: asyncio.Semaphore(size - 1) for name in LEVELS | {"OTHER"}}

    async def store(self, room, username, event, key_hash=None):
        start = monotonic()
        lane = self.lanes.get(event["level"].strip().upper(), self.lanes["OTHER"])
        async with asyncio.timeout(10), lane, self.pool.connection() as conn:
            acquired = monotonic()
            if username is None and key_hash:
                cur = await conn.execute(self.db.LOOKUP_KEY, (key_hash,))
                principal = await cur.fetchone()
                if not principal:
                    raise InvalidCredential
                username = principal["username"]
                key_hash = None
            cur = await conn.execute("""
                SELECT r.owner_type,r.owner_id,r.shared_with,o.members,
                       u.data->>'type' AS user_type,u.data->>'avatar_url' AS avatar
                FROM rooms r JOIN users u ON u.username=%s
                LEFT JOIN organisations o ON r.owner_type='org' AND o.name=r.owner_id
                WHERE r.room=%s AND (%s::text IS NULL OR EXISTS (
                    SELECT 1 FROM api_keys WHERE key_hash=%s AND username=u.username))
            """, (username, room, key_hash, key_hash))
            access = await cur.fetchone()
            if not access or not self.db.has_access(access, username, True):
                raise PermissionError("No write access to room")
            cur = await conn.execute("""
                INSERT INTO logs(room, username, avatar_url, level, module, message,
                                 timestamp, size_bytes)
                VALUES (%s,%s,%s,%s,%s,%s,%s,octet_length(%s::text))
                RETURNING id,username,avatar_url,level,module,message,timestamp::text
            """, (room, username, access["avatar"], event["level"], event["module"],
                  event["message"], event["timestamp"], Jsonb(event)))
            row = await cur.fetchone()
        metrics.debug("log id=%s wait_ms=%.2f db_ms=%.2f", row["id"],
                      (acquired-start)*1000, (monotonic()-acquired)*1000)
        return row
