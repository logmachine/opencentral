"""Run only against a disposable local database, Redis and server."""
import asyncio
import json
import os
import statistics
import time
import uuid
from datetime import datetime, timezone

import psycopg
import redis
import socketio

URL = "http://127.0.0.1:5040"
clock = time.perf_counter


async def run(n=3000):
    room = uuid.uuid4().hex
    token = uuid.uuid4().hex
    db = psycopg.connect(os.environ["DATABASE_URL"], autocommit=True)
    db.execute("INSERT INTO users(username) VALUES (%s)", (room,))
    db.execute("INSERT INTO rooms(room,owner_type,owner_id) VALUES (%s,'user',%s)", (room, room))
    redis.Redis.from_url(os.environ["REDIS_URL"]).setex(
        f"lm:session:{token}", 300, json.dumps({"user": {"username": room}}))
    viewer, sender = socketio.AsyncClient(), socketio.AsyncClient()
    received, sent, acks = [], {}, []
    done = asyncio.Event()

    @viewer.on("log")
    def receive(log):
        received.append((log["message"], clock(), log["level"]))
        if len(received) == n:
            done.set()

    for client in (viewer, sender):
        await client.connect(URL, auth={"token": token}, transports=["websocket"],
                             socketio_path="api/socket.io")
    await viewer.call("join", {"room": room}, timeout=3)
    window = asyncio.Semaphore(100)

    async def send(i):
        async with window:
            level = "INFO" if i % 100 == 99 else "WARNING"
            event = dict(user=room, module="bench", message=str(i), level=level,
                         timestamp=datetime.now(timezone.utc).isoformat())
            sent[str(i)] = clock()
            ack = await sender.call("log", {"room": room, "data": event}, timeout=15)
            assert ack["status"] in ("queued", "persisted"), ack
            acks.append(clock())

    start = clock()
    await asyncio.gather(*(send(i) for i in range(n)))
    await asyncio.wait_for(done.wait(), 5)
    elapsed = max(acks[-1], received[-1][1]) - start
    for client in (viewer, sender):
        await client.disconnect()
    rows = db.execute("SELECT message,level FROM logs WHERE room=%s", (room,)).fetchall()
    expected = {(str(i), "INFO" if i % 100 == 99 else "WARNING") for i in range(n)}
    assert len(rows) == len(received) == n and set(rows) == expected
    assert {(m, level) for m, _, level in received} == expected
    lat = [(t - sent[m]) * 1000 for m, t, _ in received]
    info = [(t - sent[m]) * 1000 for m, t, level in received if level == "INFO"]
    print(f"{n/elapsed:.1f} events/s, p95 {statistics.quantiles(lat,n=100,method='inclusive')[94]:.1f} ms, "
          f"INFO p95 {statistics.quantiles(info,n=100,method='inclusive')[94]:.1f} ms, max {max(info):.1f} ms", flush=True)
    db.close()


if __name__ == "__main__":
    for _ in range(3):
        asyncio.run(run())
