from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from app.api.websocket import router as websocket_router
from app.database.database import initialize_database
from app.services.classification_service import classification_service
from app.services.mqtt_service import mqtt_service

STATIC_DIRECTORY = Path(__file__).parent / "app" / "static"


@asynccontextmanager
async def lifespan(_: FastAPI):
    await initialize_database()
    classification_service.initialize()
    mqtt_service.start()
    try:
        yield
    finally:
        mqtt_service.stop()


app = FastAPI(title="Project Integrator IoT", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=STATIC_DIRECTORY), name="static")
app.include_router(websocket_router)


@app.get("/", include_in_schema=False)
async def dashboard() -> FileResponse:
    return FileResponse(STATIC_DIRECTORY / "index.html")
