import asyncio
from fastapi import WebSocket

class ConnectionManager:
    def __init__(self):
        self.active_connections: dict[WebSocket, asyncio.Task] = {}

    async def connect(self, websocket: WebSocket, task: asyncio.Task):
        await websocket.accept()
        self.active_connections[websocket] = task

    def disconnect(self, websocket: WebSocket):
        task = self.active_connections.pop(websocket, None)
        if task and not task.done():
            task.cancel()

    async def send_to(self, websocket: WebSocket, message: str):
        try:
            await websocket.send_text(message)
        except Exception:
            self.disconnect(websocket)


manager = ConnectionManager()