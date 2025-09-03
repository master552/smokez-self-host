import asyncio
import json
import logging
from functools import partial
from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from pydantic import BaseModel, Field, ValidationError

from core.connection_manager import manager
from services.discord_gateway import DiscordGatewayClient

router = APIRouter()
logger = logging.getLogger(__name__)

class TokenData(BaseModel):
    token: str = Field(..., min_length=50)

async def start_discord_listener(websocket: WebSocket, token: str):
    bound_broadcast = partial(manager.send_to, websocket)
    client = DiscordGatewayClient(token=token, broadcast_callback=bound_broadcast)
    try:
        await client.listen()
    except asyncio.CancelledError:
        logger.info("Discord listener task was cancelled.")
    finally:
        if client.ws:
            await client.ws.close()
        logger.info("Discord listener task has been shut down.")


@router.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    discord_task = None
    try:
        raw_data = await websocket.receive_text()
        token_data = TokenData.model_validate_json(raw_data)

        logger.info("Client connected. Starting dedicated Discord listener.")
        discord_task = asyncio.create_task(
            start_discord_listener(websocket, token_data.token)
        )
        
        manager.active_connections[websocket] = discord_task
        
        await manager.send_to(
            websocket, json.dumps({"status": "Discord listener started for this session."})
        )

        while not discord_task.done():
            await asyncio.sleep(1)

    except WebSocketDisconnect:
        logger.info("Client disconnected from FastAPI.")
    except ValidationError as e:
        logger.warning(f"Invalid token data from client: {e}")
        await websocket.close(code=4001, reason="Invalid token payload")
    except Exception as e:
        logger.error(f"An unexpected error occurred: {e}")
        await websocket.close(code=1011)
    finally:
        manager.disconnect(websocket)
        logger.info("Websocket connection and its resources have been cleaned up.")