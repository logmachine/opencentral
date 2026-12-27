"""Build frontend/dist with VITE_API_URL=http://127.0.0.1:5040/api before running."""

import asyncio
import json
import os
import uuid
from datetime import datetime, timezone

import psycopg
import redis
import socketio
from bench import URL
from playwright.async_api import async_playwright


async def main():
    room = uuid.uuid4().hex
    db = psycopg.connect(os.environ["DATABASE_URL"], autocommit=True)
    db.execute("INSERT INTO users(username) VALUES (%s)", (room,))
    db.execute("INSERT INTO rooms(room,owner_type,owner_id) VALUES (%s,'user',%s)", (room, room))
    db.execute(
        """INSERT INTO logs(room,username,level,module,message)
                  SELECT %s,%s,'INFO','ui',i::text FROM generate_series(1,250) i""",
        (room, room),
    )
    redis.Redis.from_url(os.environ["REDIS_URL"]).setex(
        f"lm:session:{room}", 300, json.dumps({"user": {"username": room}})
    )
    async with async_playwright() as pw:
        browser = await pw.chromium.launch(
            executable_path=os.environ.get("CHROMIUM", "/usr/bin/chromium")
        )
        page = await browser.new_page()
        errors = []
        page.on("pageerror", lambda exc: errors.append(str(exc)))
        page.set_default_timeout(30000)
        await page.context.add_cookies([dict(name="logmachine_auth_session", value=room, url=URL)])
        await page.route("https://**", lambda request: request.abort())
        await page.add_init_script("""
            window.connections = [];
            const Original = window.WebSocket;
            window.WebSocket = class extends Original {
              constructor(...args) {
                super(...args);
                if (this.url.includes('/api/socket.io')) window.connections.push(this);
              }
            };
        """)
        await page.goto(URL + "/logs?room=" + room, wait_until="domcontentloaded")
        await page.get_by_text("100 entries", exact=True).wait_for()
        await page.get_by_text("Older logs").click()
        await page.get_by_text("150", exact=True).wait_for()
        await page.get_by_text("Return to live").click()
        await page.get_by_text("250", exact=True).wait_for()
        sender = socketio.AsyncClient()
        await sender.connect(
            URL, auth={"token": room}, transports=["websocket"], socketio_path="api/socket.io"
        )

        async def send(i):
            event = dict(
                user=room,
                level="INFO",
                timestamp=datetime.now(timezone.utc).isoformat(),
                module="browser",
                message=f"live-{i}",
                context={"id": i},
            )
            ack = await sender.call("log", {"room": room, "data": event}, timeout=10)
            assert ack["persisted"]

        for i in range(0, 2100, 50):
            await asyncio.gather(*(send(j) for j in range(i, i + 50)))
        await page.get_by_text("2000 entries", exact=True).wait_for()
        count = await page.locator("[data-log-id]").count()
        assert 0 < count < 40, count
        await page.locator("[data-log-viewport]").evaluate("el => el.scrollTop=el.scrollHeight")
        await page.wait_for_timeout(400)
        await page.get_by_placeholder("Filter by log message...").fill("live-2099")
        await page.get_by_text("live-2099", exact=True).wait_for()
        await page.locator("summary").first.click()
        await page.get_by_text('"id": 2099', exact=False).first.wait_for()
        await page.get_by_placeholder("Filter by log message...").fill("")
        await page.evaluate("window.connections.at(-1).close()")
        await send(2100)
        await page.wait_for_function("window.connections.length >= 2")
        await page.get_by_text("live-2100", exact=True).wait_for()
        await page.get_by_text("100 entries", exact=True).wait_for()
        await send(2101)
        await page.get_by_text("101 entries", exact=True).wait_for()
        await page.get_by_text("live-2101", exact=True).wait_for()
        assert not errors, errors
        print(
            f"Dashboard passed, history, filtering, context, reconnect, {count} mounted cards for 2000 rows"
        )
        await sender.disconnect()
        await browser.close()


if __name__ == "__main__":
    asyncio.run(main())
