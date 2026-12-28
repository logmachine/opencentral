"""Synchronized 100-room soak. Run via tests/run.sh against a disposable local stack.

A sender and an observer per room use separate workers. Sequence numbers and
database IDs allow exact reconciliation without keeping the payloads in RAM.
"""

import asyncio
import json
import math
import os
import sys
import time
import uuid
from array import array
from collections import Counter
from datetime import UTC, datetime

import psutil
import psycopg
import redis
import socketio

sec = int(os.environ.get("DURATION", "3600"))
if sec < 1:
    raise ValueError("DURATION must be positive")
n = sec * 10
clock = time.monotonic
proc = [psutil.Process(int(pid)) for pid in sys.argv[1:]]
workers = len(proc)


def percent(hist):
    cnt = sum(hist.values())
    result = []
    done = 0
    for t in sorted(hist):
        done += hist[t]
        while len(result) < 3 and done * 100 >= cnt * [50, 95, 99][len(result)]:
            result.append(t)
    return result


def level(i, j):
    return ["INFO", "WARNING", "ERROR", "SUCCESS"][(i + j) % 4]


def room(i):
    return f"room{i:03d}"


def url(i):
    return f"http://127.0.0.1:{5040 + i % workers}"


def ts():
    return datetime.now(UTC).isoformat()


class Room:
    def __init__(self, i):
        self.i = i
        self.name = room(i)
        self.sender = socketio.AsyncClient(reconnection=False)
        self.listener = socketio.AsyncClient(reconnection=False)
        # Index arrays by sequence. Zero indicates an absent acknowledgment or delivery.
        self.t = array("d", [0]) * n
        self.ack = array("q", [0]) * n
        self.live = array("q", [0]) * n
        self.hist = Counter()
        self.errors = Counter()
        self.count = 0
        self.na = 0
        self.sent = 0
        self.listener.on("log", self.receive)
        self.listener.on("disconnect", self.disconnected)
        self.sender.on("disconnect", self.disconnected)

    def disconnected(self, *args):
        self.errors["disconnect"] += 1

    def receive(self, data):
        at = clock()
        if data.get("room") != self.name or data.get("username") != self.name:
            self.errors["wrong_room"] += 1
            return
        try:
            j = data["context"]["seq"]
            if (
                not 0 <= j < n
                or data["message"] != f"{self.name}-{j}"
                or data["level"] != level(self.i, j)
            ):
                self.errors["payload"] += 1
                return
            if self.live[j]:
                self.errors["duplicates"] += 1
            self.live[j] = data["id"]
            self.count += 1
            ms = round((at - self.t[j]) * 1000)
            self.hist[ms] += 1
            levels[data["level"]][ms] += 1
        except (KeyError, IndexError, TypeError, ValueError, OverflowError) as e:
            self.errors[str(type(e))] += 1

    async def connect(self, token):
        for c, k in ((self.sender, self.i), (self.listener, self.i + 1)):
            await c.connect(
                url(k),
                auth={"token": token},
                transports=["websocket"],
                socketio_path="api/socket.io",
                wait_timeout=12,
            )
        r = await self.listener.call("join", {"room": self.name}, timeout=12)
        assert not r, r

    async def send(self, j, stamp):
        ev = {
            "user": self.name,
            "module": "regression",
            "level": level(self.i, j),
            "message": f"{self.name}-{j}",
            "context": {"seq": j},
            "timestamp": stamp,
        }
        self.t[j] = clock()
        self.sent += 1
        try:
            r = await self.sender.call("log", {"room": self.name, "data": ev}, timeout=15)
            if r.get("persisted"):
                self.ack[j] = r["id"]
                self.na += 1
            else:
                self.errors[str(r.get("code", "rejected"))] += 1
        except (socketio.exceptions.SocketIOError, OSError, AttributeError, KeyError, TypeError) as e:
            self.errors[type(e).__name__] += 1


levels = {k: Counter() for k in ["INFO", "WARNING", "ERROR", "SUCCESS"]}


async def main():
    db = psycopg.connect(os.environ["DATABASE_URL"], autocommit=True)
    cache = redis.Redis.from_url(os.environ["REDIS_URL"])
    rooms = [Room(i) for i in range(100)]
    tokens = [uuid.uuid4().hex for _ in rooms]
    with db.cursor() as c:
        c.executemany("INSERT INTO users(username) VALUES (%s)", [(r.name,) for r in rooms])
        c.executemany(
            "INSERT INTO rooms(room,owner_type,owner_id) VALUES (%s,'user',%s)",
            [(r.name, r.name) for r in rooms],
        )
    for r, token in zip(rooms, tokens):
        cache.setex("lm:session:" + token, sec + 900, json.dumps({"user": {"username": r.name}}))
    for i in range(0, 100, 10):
        await asyncio.gather(*(r.connect(tokens[r.i]) for r in rooms[i : i + 10]))
    for p in proc:
        p.cpu_percent()
    print("ready", ts(), workers, sec, "seconds", n * 100, "planned")
    tasks = set()
    peak = 0
    late = 0
    maxlag = 0
    previous = Counter()
    scheduler = Counter()
    start = clock()
    for j in range(n):
        target = start + j / 10
        await asyncio.sleep(max(0, target - clock()))
        lag = clock() - target
        scheduler[round(lag * 1000)] += 1
        late += lag > 0.1
        maxlag = max(maxlag, lag)
        # Log any unsent rounds as a test failure during reconciliation.
        if len(tasks) > 5000:
            print("client backlogged", j, len(tasks))
            continue
        stamp = ts()
        for r in rooms:
            task = asyncio.create_task(r.send(j, stamp))
            tasks.add(task)
            task.add_done_callback(tasks.discard)
        peak = max(peak, len(tasks))
        if j and not j % 600:
            now = Counter()
            for h in levels.values():
                now.update(h)
            print("interval", j // 600, percent(now - previous), "scheduler_ms", percent(scheduler))
            scheduler.clear()
            previous = now
            print(
                "minute",
                j // 600,
                ts(),
                "acks",
                sum(r.na for r in rooms),
                "received",
                sum(r.count for r in rooms),
                "min",
                min(r.count for r in rooms),
                "errors",
                sum(sum(r.errors.values()) for r in rooms),
                "rssMiB",
                [round(p.memory_info().rss / 2**20, 1) for p in proc],
                "cpu",
                [p.cpu_percent() for p in proc],
                "late",
                late,
                "peak",
                peak,
            )
    await asyncio.sleep(max(0, start + sec - clock()))
    await asyncio.gather(*tasks)
    for _ in range(100):
        if all(r.count >= r.na for r in rooms):
            break
        await asyncio.sleep(0.1)
    final = Counter()
    for h in levels.values():
        final.update(h)
    print(
        "interval", math.ceil(sec / 60), percent(final - previous), "scheduler_ms", percent(scheduler)
    )
    print(
        "drained",
        ts(),
        clock() - start,
        "peak pending",
        peak,
        "late rounds",
        late,
        "max lag",
        maxlag,
        "RSS",
        [round(p.memory_info().rss / 2**20, 1) for p in proc],
    )
    hist = Counter()
    rows = []
    total = db.execute("SELECT count(*) FROM logs").fetchone()[0]
    # Match each stored row against both independent observations by ID.
    for r in rooms:
        hist.update(r.hist)
        with db.cursor() as c:
            c.execute(
                """SELECT id, (context->>'seq')::int, username, level, message FROM logs WHERE room=%s""",
                (r.name,),
            )
            stored = array("q", [0]) * n
            for id, j, user, sev, msg in c:
                if stored[j]:
                    r.errors["storage_duplicate"] += 1
                if user != r.name or sev != level(r.i, j) or msg != f"{r.name}-{j}":
                    r.errors["storage_mismatch"] += 1
                stored[j] = id
            rows.append(
                {
                    "room": r.name,
                    "sent": r.sent,
                    "ack": r.na,
                    "live": r.count,
                    "stored": c.rowcount,
                    "match": stored == r.ack == r.live,
                    "latency": percent(r.hist),
                    "errors": dict(r.errors),
                }
            )
        if (r.i + 1) % 20 == 0:
            print("verified", r.i + 1)
    result = {
        "duration": sec,
        "scheduled": n * 100,
        "sent": sum(x["sent"] for x in rows),
        "ack": sum(x["ack"] for x in rows),
        "live": sum(x["live"] for x in rows),
        "stored": total,
        "latency": percent(hist),
        "per_level": {k: percent(v) for k, v in levels.items()},
        "worst_room_p95": max((x["latency"][1] if x["latency"] else 0) for x in rows),
        "bad_rooms": [x for x in rows if not x["match"] or x["errors"] or x["stored"] != n],
    }
    print("result", json.dumps(result))
    for row in rows:
        print("room", json.dumps(row))
    await asyncio.gather(*(c.disconnect() for r in rooms for c in (r.listener, r.sender)))
    db.close()
    assert not result["bad_rooms"] and total == n * 100


if __name__ == "__main__":
    if workers != 4:
        raise ValueError("Expected four local worker PIDs")
    asyncio.run(main())
