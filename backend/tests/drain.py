"""Graceful shutdown of an active batch with a disconnected caller."""

import asyncio
import os

import psycopg
from db import DB
from ingestion import Busy, Ingestion


async def main():
    db = psycopg.connect(os.environ["DATABASE_URL"], autocommit=True)
    db.execute("""INSERT INTO users(username) VALUES ('drain');
                  INSERT INTO rooms(room,owner_type,owner_id) VALUES ('drain','user','drain')""")
    worker = Ingestion(DB())
    published = []
    first = asyncio.Event()
    release = asyncio.Event()

    async def broadcast(room, row, sid):
        first.set()
        await release.wait()
        published.append(row["message"])

    def send(i):
        data = {
            "level": "INFO",
            "module": "test",
            "message": str(i),
            "context": {},
            "timestamp": "2026-01-01T00:00:00Z",
        }
        return worker.submit("drain", "drain", data, None, None, broadcast, 128)

    async with worker.pool:
        jobs = [asyncio.create_task(send(i)) for i in range(120)]
        await asyncio.wait_for(first.wait(), 3)
        jobs[-1].cancel()
        drain = asyncio.create_task(worker.drain())
        await asyncio.sleep(0)
        assert not drain.done()
        try:
            await send(121)
        except Busy:
            pass
        else:
            raise AssertionError("accepted work while draining")
        release.set()
        await asyncio.wait_for(drain, 3)
        await asyncio.gather(*jobs[:-1])
        assert jobs[-1].cancelled()
        assert worker.pending == worker.pending_bytes == 0
        assert published == list(map(str, range(120)))
        assert db.execute("SELECT count(*) FROM logs WHERE room='drain'").fetchone()[0] == 120
        assert worker.stats["batches"] == 3
        print("Shutdown drained three batches in order including an abandoned request")
    db.close()


if __name__ == "__main__":
    asyncio.run(main())
