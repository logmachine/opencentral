"""Paced, bounded client. No retries or catch-up after saturation."""

import asyncio
import collections
import json
import os
import time
import uuid
from datetime import datetime, timezone

import aiohttp
import psutil
import psycopg
import redis
import socketio

PORT = int(os.getenv("LOAD_PORT", "5040"))
URL = f"http://127.0.0.1:{PORT}"

clock = time.perf_counter


def percentiles(hist):
    total = sum(hist.values())
    result = {}
    count = 0
    for ms, n in sorted(hist.items()):
        count += n
        for pct in (50, 95, 99):
            if count * 100 >= pct * total:
                result.setdefault(pct, ms)
    return result


async def trial(rate, seconds):
    room = uuid.uuid4().hex
    cache = redis.Redis.from_url(os.environ["REDIS_URL"])
    cache.setex(f"lm:session:{room}", seconds + 120, json.dumps({"user": {"username": room}}))
    db = psycopg.connect(os.environ["DATABASE_URL"], autocommit=True)
    db.execute("""INSERT INTO users(username,data) VALUES (%s,'{"type":"admin"}')""", (room,))
    db.execute("INSERT INTO rooms(room,owner_type,owner_id) VALUES (%s,'user',%s)", (room, room))
    viewer, sender = socketio.AsyncClient(), socketio.AsyncClient()
    hist, info, counts = (collections.Counter() for _ in range(3))
    limit = rate * seconds
    seen, acked = bytearray(limit), bytearray(limit)
    app = psutil.Process(int(os.environ["APP_PID"]))
    cpu = sum(app.cpu_times()[:2])
    start_rss = app.memory_info().rss
    pending = set()

    @viewer.on("log")
    def receive(row):
        now = clock()
        seq, stamp = row["message"].split(":")
        i = int(seq)
        seen[i] += 1
        counts["received"] += 1
        counts["wrong_level"] += row["level"] != ("INFO" if i % 100 == 99 else "WARNING")
        ms = round((now - float(stamp)) * 1000)
        hist[ms] += 1
        if row["level"] == "INFO":
            info[ms] += 1

    for client in (viewer, sender):
        await client.connect(
            URL, auth={"token": room}, transports=["websocket"], socketio_path="api/socket.io"
        )
    await viewer.call("join", {"room": room}, timeout=5)

    async def send(i):
        event = dict(
            user=room,
            module="load",
            message=f"{i}:{clock()}",
            level="INFO" if i % 100 == 99 else "WARNING",
            timestamp=datetime.now(timezone.utc).isoformat(),
        )
        try:
            ack = await sender.call("log", {"room": room, "data": event}, timeout=15)
            if ack.get("persisted"):
                acked[i] = 1
                counts["acks"] += 1
            else:
                counts[str(ack.get("code", "errors"))] += 1
        except Exception as exc:
            counts[type(exc).__name__] += 1

    async def sample():
        async with await psycopg.AsyncConnection.connect(
            os.environ["DATABASE_URL"], autocommit=True
        ) as monitor:
            while True:
                await asyncio.sleep(0.25)
                cur = await monitor.execute("SELECT count(*) FROM pg_locks WHERE NOT granted")
                waiting = (await cur.fetchone())[0]
                counts["peak_waiting_locks"] = max(counts["peak_waiting_locks"], waiting)

    sampler = asyncio.create_task(sample())
    start = clock()
    i = 0
    while i < limit:
        await asyncio.sleep(max(0, start + i / rate - clock()))
        due = min(limit, int((clock() - start) * rate) + 1)
        for j in range(i, due):
            if len(pending) >= 256 or clock() - start >= seconds:
                counts["unsent"] += 1
                continue
            task = asyncio.create_task(send(j))
            pending.add(task)
            task.add_done_callback(pending.discard)
        if i // (60 * rate) != due // (60 * rate):
            print(
                f"minute {due // (60 * rate)} received={counts['received']} acks={counts['acks']} "
                f"unsent={counts['unsent']} rss={app.memory_info().rss / 2**20:.1f} MiB",
                flush=True,
            )
        i = due
    await asyncio.gather(*pending)
    for _ in range(100):
        if counts["received"] >= counts["acks"]:
            break
        await asyncio.sleep(0.05)
    duration = clock() - start
    sampler.cancel()
    try:
        await sampler
    except asyncio.CancelledError:
        pass
    async with aiohttp.ClientSession() as http:
        async with http.get(
            URL + "/api/ingestion/metrics", headers={"Authorization": "Bearer " + room}
        ) as r:
            if r.status != 404:  # Phase 2 has no per-worker metrics endpoint.
                r.raise_for_status()
                metrics = await r.json()
                counts["worker_peak_lag_ms"] = metrics.get("max_loop_lag_ms")
                counts["worker_pool_waits"] = metrics["pool"].get("requests_queued", 0)
    stored = bytearray(limit)
    with db.cursor() as cur:
        with cur.copy(
            "COPY (SELECT split_part(message,':',1) FROM logs WHERE room=%s) TO STDOUT", (room,)
        ) as rows:
            for row in rows.rows():
                stored[int(row[0])] += 1
    print(
        json.dumps(
            dict(
                port=PORT,
                rate=rate,
                duration=round(duration, 2),
                **counts,
                stored=sum(stored),
                matched=stored == seen == acked,
                throughput=round(sum(stored) / duration, 1),
                latency_ms=percentiles(hist),
                info_ms=percentiles(info),
                cpu_pct=round(100 * (sum(app.cpu_times()[:2]) - cpu) / duration, 1),
                rss_start_mb=round(start_rss / 2**20, 1),
                rss_end_mb=round(app.memory_info().rss / 2**20, 1),
            )
        ),
        flush=True,
    )
    for client in (sender, viewer):
        await client.disconnect()
    db.close()
    assert stored == seen == acked and not counts["wrong_level"]
    assert sum(stored) + counts["unsent"] == limit


if __name__ == "__main__":
    for rate in os.getenv("RATES", "500 1000 2000 5000").split():
        asyncio.run(trial(int(rate), int(os.getenv("DURATION", "60"))))
