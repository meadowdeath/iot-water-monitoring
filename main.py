from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from app.api.websocket import router as websocket_router
from app.core.config import alert_settings_from_env
from app.database.database import initialize_database
from app.services import telemetry_service
from app.services.alert_service import AlertService
from app.services.classification_service import classification_service
from app.services.mqtt_service import mqtt_service
from app.services.telegram_service import TelegramService

STATIC_DIRECTORY = Path(__file__).parent / "app" / "static"


@asynccontextmanager
async def lifespan(_: FastAPI):
    await initialize_database()
    classification_service.initialize()
    settings = alert_settings_from_env()
    telegram = TelegramService(settings) if settings.telegram_enabled else None
    alerts = AlertService(settings, telegram)
    try:
        await alerts.start()
        telemetry_service.alert_service = alerts
        mqtt_service.start()
        yield
    finally:
        telemetry_service.alert_service = None
        try:
            mqtt_service.stop()
        finally:
            await alerts.stop()


app = FastAPI(title="Project Integrator IoT", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=STATIC_DIRECTORY), name="static")
app.include_router(websocket_router)


@app.get("/", include_in_schema=False)
async def dashboard() -> FileResponse:
    return FileResponse(STATIC_DIRECTORY / "index.html")
