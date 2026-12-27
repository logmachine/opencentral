"""Deterministic backpressure, order, isolation and drain with a held database writer."""

import asyncio
import json
import os
from datetime import datetime, timezone

import aiohttp
import psycopg
import redis
import socketio
from bench import URL


async def main():
    db = psycopg.connect(os.environ["DATABASE_URL"], autocommit=True)
    db.execute("""INSERT INTO users(username,data) VALUES ('owner','{"type":"admin"}');
                  INSERT INTO rooms(room,owner_type,owner_id) VALUES ('hot','user','owner'),
                    ('quiet','user','owner');
                  CREATE FUNCTION block_hot() RETURNS trigger LANGUAGE plpgsql AS $$
                  BEGIN
                    IF NEW.room='hot' AND NEW.level='WARNING' THEN
                      PERFORM pg_advisory_xact_lock_shared(7832);
                    END IF;
                    RETURN NEW;
                  END; $$;
                  CREATE TRIGGER hold BEFORE INSERT ON logs FOR EACH ROW
                  EXECUTE FUNCTION block_hot();""")
    redis.Redis.from_url(os.environ["REDIS_URL"]).setex(
        "lm:session:demo", 60, json.dumps({"user": {"username": "owner"}})
    )
    client = socketio.AsyncClient()
    await client.connect(
        URL, auth={"token": "demo"}, transports=["websocket"], socketio_path="api/socket.io"
    )
    event = dict(
        user="owner",
        level="WARNING",
        module="pressure",
        message="test",
        timestamp=datetime.now(timezone.utc).isoformat(),
    )
    async with aiohttp.ClientSession(base_url=URL, headers={"Authorization": "Bearer demo"}) as http:

        async def metrics():
            async with http.get("/api/ingestion/metrics") as r:
                return await r.json()

        async def send(room, data):
            async with http.post("/api/logs", params={"room": room}, json=data) as r:
                return r.status

        assert await send("hot", dict(event, message="x" * 270000)) == 413
        assert await send("hot", dict(event, timestamp="bogus")) == 422
        db.execute("SELECT pg_advisory_lock(7832)")
        acks = []

        def collect(data):
            acks.append(data)

        try:
            for i in range(8):
                await client.emit(
                    "log", {"room": "hot", "data": dict(event, message=str(i))}, callback=collect
                )
            async with asyncio.timeout(2):
                while (await metrics())["pending"] != 8:
                    await asyncio.sleep(0.01)
            assert await send("hot", event) == 429
            assert (await client.call("log", {"room": "hot", "data": event}, timeout=1))["code"] == 429
            assert await send("quiet", dict(event, level="INFO")) == 200
            assert await send("quiet", event) == 200
            assert not acks
        finally:
            db.execute("SELECT pg_advisory_unlock(7832)")
        async with asyncio.timeout(3):
            while len(acks) < 8:
                await asyncio.sleep(0.01)
        assert [a["id"] for a in acks] == sorted(a["id"] for a in acks)
        assert db.execute("SELECT message FROM logs WHERE room='hot' ORDER BY id").fetchall() == [
            (str(i),) for i in range(8)
        ]
        stats = await metrics()
        assert stats["pending"] == stats["pending_bytes"] == 0
        assert stats["rejected"] == 2 and stats["stored"] == 10
        print(
            "Overload checks passed, quiet room delivered, rejected messages absent, ordered batch writes"
        )
    await client.disconnect()
    db.close()


if __name__ == "__main__":
    asyncio.run(main())
