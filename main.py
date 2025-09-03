import asyncio
from fastapi import FastAPI
from api.endpoints import websocket
from core.connection_manager import manager

app = FastAPI(title="Smokez Tool Notifier")

app.include_router(websocket.router)

@app.on_event("shutdown")
async def shutdown_event():
    for websocket, task in manager.active_connections.items():
        if task and not task.done():
            task.cancel()

    tasks = [task for task in manager.active_connections.values() if task]
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)