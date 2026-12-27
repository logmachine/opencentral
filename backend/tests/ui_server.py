"""Serve the built Vue app from the same loopback origin as the API."""

from pathlib import Path

from app import app
from app import sio_app as sio_app
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

dist = Path(__file__).resolve().parents[2] / "frontend/dist"
app.mount("/assets", StaticFiles(directory=dist / "assets"))


@app.get("/logs")
def viewer():
    return FileResponse(dist / "index.html")
