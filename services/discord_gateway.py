import asyncio
import json
import random
import logging
from typing import Any, Awaitable, Callable

import websockets
import websockets.exceptions

from core.config import settings

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

BroadcastCallback = Callable[[str], Awaitable[None]]

class DiscordGatewayClient:
    def __init__(self, token: str, broadcast_callback: BroadcastCallback):
        self.token = token
        self.broadcast = broadcast_callback
        self.ws: websockets.WebSocketClientProtocol | None = None
        self.last_sequence = None
        self.session_id: str | None = None
        self.resume_gateway_url: str | None = None
        self.heartbeat_task: asyncio.Task | None = None
        self.is_resuming = False

    async def _send_json(self, payload: dict[str, Any]):
        if self.ws:
            await self.ws.send(json.dumps(payload))

    async def _heartbeat(self, interval: float):
        while True:
            await asyncio.sleep(interval)
            await self._send_json({"op": 1, "d": self.last_sequence})
            logger.info("Sent heartbeat.")

    async def _identify(self):
        payload = {
            "op": 2,
            "d": {
                "token": self.token,
                "properties": {
                    "os": "Windows", "browser": "Chrome", "device": "",
                    "system_locale": "en-US",
                    "browser_user_agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36"
                },
                "presence": {
                    "activities": [],
                    "status": "online",
                    "since": 0,
                    "afk": False
                },
                "compress": False,
            }
        }
        await self._send_json(payload)
        logger.info("Sent identify payload.")
        await self._subscribe_to_guilds()

    async def _resume(self):
        if not self.session_id or not self.last_sequence:
            logger.warning("No session to resume. Identifying instead.")
            await self._identify()
            return

        payload = {
            "op": 6,
            "d": {
                "token": self.token,
                "session_id": self.session_id,
                "seq": self.last_sequence,
            },
        }
        await self._send_json(payload)
        logger.info("Sent resume payload.")

    async def _subscribe_to_guilds(self):
        payload = {
            "op": 37,
            "d": {
                "subscriptions": settings.DISCORD_GUILD_ID_SUBSCRIPTIONS
            }
        }
        await self._send_json(payload)
        logger.info(f"Sent guild subscriptions payload.")

    def _parse_job_id(self, event_data: dict[str, Any]) -> str | None:
        if event_data.get("channel_id") not in settings.VALID_CHANNEL_IDS:
            return None

        embeds = event_data.get("embeds", [])
        if not embeds:
            return None

        for field in embeds[0].get("fields", []):
            field_name = field.get("name", "")
            if field_name.startswith(settings.JOB_ID_FIELD_NAME_PREFIX):
                job_id = field.get("value", "").strip("` ")
                if job_id:
                    return job_id
        return None

    async def _handle_event(self, event: dict[str, Any]):
        op_code = event.get("op")
        event_data = event.get("d")
        sequence = event.get("s")
        if sequence:
            self.last_sequence = sequence

        if op_code == 0:
            event_type = event.get("t")
            if event_type == "READY":
                self.session_id = event_data.get("session_id")
                self.resume_gateway_url = event_data.get("resume_gateway_url")
                logger.info("Discord Gateway connection is READY.")
            elif event_type == "RESUMED":
                logger.info("Successfully resumed Discord Gateway session.")
            elif event_type == "MESSAGE_CREATE":
                job_id = self._parse_job_id(event_data)
                if job_id:
                    logger.info(f"Found Job ID: {job_id}")
                    await self.broadcast(json.dumps({"job_id": job_id}))

        elif op_code == 7:
            logger.info("Received RECONNECT from Discord. Reconnecting...")
            self.is_resuming = True
            if self.ws:
                await self.ws.close(code=4000)

        elif op_code == 9:
            can_resume = event_data
            logger.warning(f"Invalid session. Can resume: {can_resume}")
            self.is_resuming = can_resume
            if self.ws:
                await self.ws.close(code=4000)
            await asyncio.sleep(random.randint(1, 5))

        elif op_code == 10:
            interval_ms = event_data["heartbeat_interval"]
            interval_sec = interval_ms / 1000.0
            if self.heartbeat_task:
                self.heartbeat_task.cancel()
            self.heartbeat_task = asyncio.create_task(self._heartbeat(interval_sec))
            logger.info(f"Received HELLO. Heartbeat interval: {interval_sec}s")
            if self.is_resuming:
                await self._resume()
            else:
                await self._identify()

        elif op_code == 11:
            logger.info("Received heartbeat ACK.")

    async def listen(self):
        gateway_url = self.resume_gateway_url or "wss://gateway.discord.gg/?v=9&encoding=json"
        while True:
            try:
                async with websockets.connect(gateway_url, max_size=None) as ws:
                    self.ws = ws
                    logger.info("Connected to Discord Gateway.")
                    async for message in self.ws:
                        event = json.loads(message)
                        await self._handle_event(event)

            except websockets.exceptions.ConnectionClosed as e:
                logger.error(f"Discord WS closed: {e.code} {e.reason}. Reconnecting...")
                if e.code not in {1000, 4004, 4010, 4011, 4012, 4013, 4014}:
                    self.is_resuming = True
                else:
                    self.is_resuming = False
                    self.session_id = None
                    self.last_sequence = None
                    self.resume_gateway_url = None
                await asyncio.sleep(random.randint(2, 6))
            
            except asyncio.CancelledError:
                logger.info("Discord listener received cancellation request.")
                raise

            except Exception as e:
                logger.critical(f"An unexpected error occurred in Discord listener: {e}. Reconnecting...")
                self.is_resuming = True
                await asyncio.sleep(5)