"""Integration checks for the disposable test server started by run.sh."""
import asyncio
import json
import os
import uuid
from datetime import datetime, timezone

import aiohttp
import psycopg
import redis
import socketio

from bench import URL


async def main():
    db = psycopg.connect(os.environ["DATABASE_URL"], autocommit=True)
    cache = redis.Redis.from_url(os.environ["REDIS_URL"])
    room = uuid.uuid4().hex
    session = uuid.uuid4().hex
    db.execute("INSERT INTO users(username) VALUES (%s)", (room,))
    db.execute("INSERT INTO rooms(room,owner_type,owner_id) VALUES (%s,'user',%s)", (room, room))
    cache.setex(f"lm:session:{session}", 300, json.dumps({"user": {"username": room}}))
    headers = {"Authorization": f"Bearer {session}"}
    event = dict(user=room, module="checks", timestamp=datetime.now(timezone.utc).isoformat(),
                 level="INFO", message="probe")
    path = "/api/logs"
    async with aiohttp.ClientSession(base_url=URL) as http:
        if db.execute("SELECT 1 FROM users WHERE username='legacy'").fetchone():
            async with http.get(path, params={"room_id":"legacy"}, headers={"Authorization":"Bearer test-key"}) as legacy:
                assert legacy.status == 200
        async with http.post("/api/auth/api-keys", json={"label": "test"}, headers=headers) as resp:
            assert resp.status == 200, await resp.text()
            key = await resp.json()
        bearer = {"Authorization": "Bearer " + key["api_key"]}
        async with http.get(path, params={"room_id": room}) as resp:
            assert resp.status == 403
        async with http.post(path, params={"room": room}, json=event) as resp:
            assert resp.status == 401
        async with http.post(path, params={"room": room}, headers=bearer, json=event) as resp:
            assert resp.status == 200, await resp.text()
            log_id = (await resp.json())["id"]
        async with http.get(path, params={"room_id": room, "include_total": "false"}, headers=bearer) as resp:
            history = await resp.json()
            assert "total_logs" not in history and history["logs"][0]["id"] == log_id
        viewer, sender = socketio.AsyncClient(), socketio.AsyncClient()
        received = asyncio.Queue()
        viewer.on("log", received.put_nowait)
        for client, token in [(viewer, session), (sender, key["api_key"])]:
            await client.connect(URL, auth={"token": token}, transports=["websocket"],
                                 socketio_path="api/socket.io")
        await viewer.call("join", {"room": room}, timeout=3)

        async def send(level):
            return await sender.call("log", {"room": room, "data": dict(event, level=level)}, timeout=8)

        # Hold only one severity in PostgreSQL until another reaches the viewer.
        db.execute("""
            CREATE FUNCTION hold_test_events() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF NEW.level IN ('WARNING','ERROR') THEN
                    PERFORM pg_advisory_xact_lock_shared(7315);
                END IF;
                RETURN NEW;
            END; $$;
            CREATE TRIGGER hold_events BEFORE INSERT ON logs FOR EACH ROW
            EXECUTE FUNCTION hold_test_events();
        """)
        for level in ("WARNING", "ERROR"):
            db.execute("SELECT pg_advisory_lock(7315)")
            blocked = [asyncio.create_task(send(level)) for _ in range(20)]
            try:
                async with asyncio.timeout(3):
                    while db.execute("SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND NOT granted").fetchone()[0] < 1:
                        await asyncio.sleep(.01)
                async with asyncio.timeout(2):
                    ack = await send("INFO")
                    first = await received.get()
                    assert first["level"] == "INFO" and first["id"] == ack["id"]
                    assert not any(task.done() for task in blocked)
            finally:
                db.execute("SELECT pg_advisory_unlock(7315)")
            assert all(reply["persisted"] for reply in await asyncio.gather(*blocked))
            for _ in blocked:
                assert (await asyncio.wait_for(received.get(), 2))["level"] == level
            print(f"INFO reached listener with 20 {level} writes still outstanding")
        db.execute("DROP TRIGGER hold_events ON logs; DROP FUNCTION hold_test_events()")
        async with http.delete("/api/auth/api-keys/" + key["id"], headers=headers) as resp:
            assert resp.status == 200
        assert (await send("INFO"))["status"] == "error"
        async with http.post(path, params={"room": room}, headers=bearer, json=event) as resp:
            assert resp.status == 401
        for client in (sender, viewer):
            await client.disconnect()
        assert db.execute("SELECT count(*) FROM logs WHERE room=%s", (room,)).fetchone()[0] == 43
    db.close()
    print("HTTP, history, revocation and isolated writes passed")


if __name__ == "__main__":
    asyncio.run(main())
