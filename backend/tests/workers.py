"""Two independent backend listeners using the same Redis and PostgreSQL."""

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
    room = uuid.uuid4().hex
    db = psycopg.connect(os.environ["DATABASE_URL"], autocommit=True)
    db.execute("""INSERT INTO users(username,data) VALUES (%s,'{"type":"admin"}')""", (room,))
    for name in (room, "second"):
        db.execute("INSERT INTO rooms(room,owner_type,owner_id) VALUES (%s,'user',%s)", (name, room))
    cache = redis.Redis.from_url(os.environ["REDIS_URL"])
    cache.setex(f"lm:session:{room}", 300, json.dumps({"user": {"username": room}}))
    other = "http://127.0.0.1:5041"
    viewer, sender = socketio.AsyncClient(), socketio.AsyncClient()
    received, presence = asyncio.Queue(), asyncio.Queue()
    viewer.on("log", received.put_nowait)
    viewer.on("room:presence", presence.put_nowait)
    for client, origin, transport in [(viewer, URL, "polling"), (sender, other, "websocket")]:
        await client.connect(
            origin, auth={"token": room}, transports=[transport], socketio_path="api/socket.io"
        )
        await client.call("join", {"room": room}, timeout=5)
        assert (await asyncio.wait_for(presence.get(), 3))["viewers"] == [room]
    await sender.call("leave", {"room": room}, timeout=5)
    assert (await asyncio.wait_for(presence.get(), 3))["viewers"] == [room]
    event = dict(
        user=room,
        module="test",
        message="hello",
        level="INFO",
        timestamp=datetime.now(timezone.utc).isoformat(),
        context={"order": {"id": 42}},
    )
    async with aiohttp.ClientSession(headers={"Authorization": f"Bearer {room}"}) as http:

        async def post(host, data, key, name=room):
            async with http.post(
                host + "/api/logs", params={"room": name}, json=data, headers={"Idempotency-Key": key}
            ) as r:
                return r.status, await r.json()

        answers = await asyncio.gather(*(post(host, event, "retry") for host in [other, URL] * 6))
        assert all(code == 200 for code, _ in answers), answers
        ids = {data["id"] for _, data in answers}
        assert len(ids) == 1
        row = await asyncio.wait_for(received.get(), 3)
        assert row["id"] in ids and row["context"] == event["context"]
        assert (await post(URL, dict(event, message="diff"), "retry"))[0] == 409
        assert (await post(URL, event, "retry", "second"))[0] == 200
        replay = await sender.call(
            "log", {"room": room, "data": dict(event, request_key="retry")}, timeout=5
        )
        assert replay["id"] in ids
        assert received.empty()
        for i in range(2):
            ack = await sender.call(
                "log", {"room": room, "data": dict(event, message=str(i))}, timeout=3
            )
            assert (await asyncio.wait_for(received.get(), 3))["id"] == ack["id"]
        async with http.get(URL + "/api/logs", params={"room_id": room, "before_id": ack["id"]}) as r:
            history = await r.json()
            assert [x["message"] for x in history["logs"]] == ["0", "hello"]
            assert history["logs"][1]["context"] == event["context"]
        stats = []
        for origin in (URL, other):
            async with http.get(origin + "/api/ingestion/metrics") as r:
                stats.append(await r.json())
        assert stats[0]["worker"] != stats[1]["worker"]
        assert sum(s["stored"] for s in stats) == 4
        assert sum(s.get("duplicates", 0) for s in stats) == 12
        print("Two workers passed, presence, delivery, conflict, replay, context, cursor, metrics")
    await sender.disconnect()
    await viewer.disconnect()
    db.close()


if __name__ == "__main__":
    asyncio.run(main())
