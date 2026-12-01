import json
import logging

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from app.services.mqtt_service import mqtt_service

logger = logging.getLogger(__name__)
router = APIRouter()


class ConnectionManager:
    def __init__(self) -> None:
        self._connections: list[WebSocket] = []

    async def connect(self, websocket: WebSocket) -> None:
        await websocket.accept()
        self._connections.append(websocket)

    def disconnect(self, websocket: WebSocket) -> None:
        if websocket in self._connections:
            self._connections.remove(websocket)

    async def broadcast(self, payload: dict) -> None:
        for connection in self._connections.copy():
            try:
                await connection.send_json(payload)
            except RuntimeError:
                self.disconnect(connection)


manager = ConnectionManager()


@router.websocket("/ws/telemetria")
async def telemetry_websocket(websocket: WebSocket) -> None:
    await manager.connect(websocket)
    try:
        while True:
            try:
                command = json.loads(await websocket.receive_text())
            except json.JSONDecodeError:
                logger.warning("Ignoring invalid WebSocket control JSON")
                continue
            if command.get("action") in {"ON", "OFF"} and set(command) == {"action"}:
                mqtt_service.publish_control(command["action"])
            else:
                logger.warning("Ignoring unsupported control command: %r", command)
    except WebSocketDisconnect:
        manager.disconnect(websocket)
