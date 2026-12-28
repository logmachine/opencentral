"""Test-only timing probes for the rooms workload. Never mounted by production."""

import json
import os
from collections import Counter
from datetime import UTC, datetime
from time import monotonic

import app

write = app.ingestion._write
broadcast = app._broadcast
samples = {"write": Counter(), "emit": Counter()}
started = None


def summary(hist):
    count = sum(hist.values())
    result = {"count": count}
    cumulative = 0
    for ms, occurrences in sorted(hist.items()):
        cumulative += occurrences
        for pct in (50, 95, 99):
            if cumulative * 100 >= count * pct:
                result.setdefault(f"p{pct}_ms", ms)
        result["max_ms"] = ms
    return result


def report():
    if any(samples.values()):
        print(
            "stages",
            json.dumps(
                {
                    "worker": os.getpid(),
                    "end": datetime.now(UTC).isoformat(),
                    **{stage: summary(hist) for stage, hist in samples.items()},
                }
            ),
            flush=True,
        )
        for hist in samples.values():
            hist.clear()


def timing(stage, begin):
    global started
    now = monotonic()
    if started is None or now - started >= 60:
        report()
        started = now
    samples[stage][round((now - begin) * 1000)] += 1


async def timed_write(*args, **kwargs):
    begin = monotonic()
    try:
        return await write(*args, **kwargs)
    finally:
        timing("write", begin)


async def timed_broadcast(*args, **kwargs):
    begin = monotonic()
    try:
        return await broadcast(*args, **kwargs)
    finally:
        timing("emit", begin)


app.ingestion._write = timed_write
app._broadcast = timed_broadcast


async def sio_app(scope, receive, send):
    try:
        await app.sio_app(scope, receive, send)
    finally:
        if scope["type"] == "lifespan":
            report()
