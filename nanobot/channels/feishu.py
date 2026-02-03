"""Feishu (Lark) channel implementation.

支持两种事件接收方式（见 event_mode）：
- long_connection：长连接（推荐），无需公网，使用 lark-oapi SDK。
- webhook：飞书 POST 到本机 URL，需公网或 ngrok。

发送消息统一走 Open API。
See: https://open.feishu.cn/document/server-side-sdk/python--sdk/preparations-before-development
"""

import asyncio
import json
import threading
import time
from typing import Any

import httpx
from aiohttp import web
from loguru import logger

from nanobot.bus.events import OutboundMessage
from nanobot.bus.queue import MessageBus
from nanobot.channels.base import BaseChannel
from nanobot.config.schema import FeishuConfig

# 飞书 API 基地址（国内）
FEISHU_API_BASE = "https://open.feishu.cn/open-apis"


class FeishuChannel(BaseChannel):
    """
    飞书通道：支持长连接（推荐，无需公网）或 webhook 接收消息，Open API 发送消息。
    长连接需安装: pip install lark-oapi；飞书后台选「使用长连接接收事件」。
    """

    name = "feishu"

    def __init__(self, config: FeishuConfig, bus: MessageBus):
        super().__init__(config, bus)
        self.config: FeishuConfig = config
        self._app: web.Application | None = None
        self._runner: web.AppRunner | None = None
        self._site: web.TCPSite | None = None
        self._token: str = ""
        self._token_expires_at: float = 0.0
        self._ws_thread: threading.Thread | None = None
        self._loop: asyncio.AbstractEventLoop | None = None

    async def _get_tenant_access_token(self) -> str:
        """获取 tenant_access_token，带缓存（约 2 小时有效）。"""
        if self._token and time.time() < self._token_expires_at - 60:
            return self._token
        async with httpx.AsyncClient() as client:
            r = await client.post(
                f"{FEISHU_API_BASE}/auth/v3/tenant_access_token/internal",
                json={
                    "app_id": self.config.app_id,
                    "app_secret": self.config.app_secret,
                },
            )
            r.raise_for_status()
            data = r.json()
            if data.get("code") != 0:
                raise RuntimeError(f"Feishu auth failed: {data}")
            self._token = data["tenant_access_token"]
            self._token_expires_at = time.time() + data.get("expire", 7200)
            return self._token

    async def _handle_webhook(self, request: web.Request) -> web.Response:
        """处理飞书事件回调：URL 校验 与 消息事件。"""
        try:
            body = await request.json()
        except Exception as e:
            logger.warning(f"Feishu webhook invalid JSON: {e}")
            return web.json_response({"error": "invalid body"}, status=400)

        # URL 校验：飞书要求 1 秒内返回 challenge
        if body.get("type") == "url_verification":
            challenge = body.get("challenge", "")
            return web.json_response({"challenge": challenge})

        # 事件回调
        if body.get("type") != "event_callback":
            return web.json_response({})

        event = body.get("event", {})
        event_type = event.get("type")

        if event_type != "im.message.receive_v1":
            return web.json_response({})

        # 3 秒内需返回 200，具体逻辑可异步执行
        asyncio.create_task(self._process_feishu_message(event))
        return web.json_response({})

    async def _process_feishu_message(self, event: dict) -> None:
        """解析飞书消息并投递到 bus。"""
        try:
            message = event.get("message", {})
            sender = event.get("sender", {})
            sender_id_obj = sender.get("sender_id", {})
            open_id = sender_id_obj.get("open_id", "")
            chat_id = message.get("chat_id", "")
            message_id = message.get("message_id", "")
            content_str = message.get("content", "{}")
            try:
                content_obj = json.loads(content_str)
                text = content_obj.get("text", "").strip()
            except json.JSONDecodeError:
                text = content_str

            if not text:
                return

            # 用于回复的 chat_id 与 发送方标识
            sender_id = open_id or str(sender.get("user_id", ""))

            await self._handle_message(
                sender_id=sender_id,
                chat_id=chat_id,
                content=text,
                metadata={
                    "message_id": message_id,
                    "open_id": open_id,
                    "chat_id": chat_id,
                },
            )
        except Exception as e:
            logger.exception(f"Feishu process message error: {e}")

    def _run_ws_listener(self) -> None:
        """在后台线程中运行 lark-oapi 长连接（阻塞）。使用 lark_oapi.ws.client.Client。"""
        try:
            from lark_oapi.core.const import FEISHU_DOMAIN
            from lark_oapi.core.enum import LogLevel
            from lark_oapi.event.dispatcher_handler import EventDispatcherHandler
            from lark_oapi.ws.client import Client as WsClient
        except ImportError as err:
            logger.error(
                "Feishu 长连接需要安装 lark-oapi: pip install nanobot-ai[feishu] 或 pip install lark-oapi"
            )
            logger.debug(f"ImportError: {err}")
            return

        encrypt_key = self.config.encrypt_key or ""
        verification_token = self.config.verification_token or "nanobot"

        def on_im_message(data: Any) -> None:
            """p2.im.message.receive_v1 回调：将 SDK 事件转为 webhook 形态并投递到主线程 asyncio。"""
            loop = self._loop
            if not loop or loop.is_closed():
                return
            ev = getattr(data, "event", None)
            if not ev or not getattr(ev, "message", None):
                return
            msg = ev.message
            sender = getattr(ev, "sender", None)
            sender_id_obj = getattr(sender, "sender_id", None) if sender else None
            open_id = getattr(sender_id_obj, "open_id", None) or ""
            user_id = getattr(sender_id_obj, "user_id", None) or ""
            event = {
                "message": {
                    "message_id": getattr(msg, "message_id", "") or "",
                    "chat_id": getattr(msg, "chat_id", "") or "",
                    "content": getattr(msg, "content", None) or "{}",
                },
                "sender": {
                    "sender_id": {"open_id": open_id, "user_id": user_id},
                    "user_id": user_id,
                },
            }
            asyncio.run_coroutine_threadsafe(
                self._process_feishu_message(event), loop
            )

        handler = (
            EventDispatcherHandler.builder(
                encrypt_key, verification_token, LogLevel.INFO
            )
            .register_p2_im_message_receive_v1(on_im_message)
            .build()
        )

        logger.info(
            "Feishu 长连接启动中（lark-oapi），请在飞书后台「事件与回调」选择「使用长连接接收事件」"
        )
        try:
            ws_client = WsClient(
                app_id=self.config.app_id,
                app_secret=self.config.app_secret,
                log_level=LogLevel.INFO,
                event_handler=handler,
                domain=FEISHU_DOMAIN,
                auto_reconnect=True,
            )
            ws_client.start()
        except Exception as e:
            logger.error(
                f"Feishu 长连接启动失败: {e}. 可改用 event_mode=webhook 或查看文档。"
            )

    async def start(self) -> None:
        """根据 event_mode 启动长连接或 webhook。"""
        if not self.config.app_id or not self.config.app_secret:
            logger.error("Feishu app_id / app_secret not configured")
            return

        self._running = True
        self._loop = asyncio.get_running_loop()

        use_ws = (self.config.event_mode or "long_connection").strip().lower() in (
            "long_connection",
            "long connection",
            "ws",
            "socket",
        )

        if use_ws:
            self._ws_thread = threading.Thread(target=self._run_ws_listener, daemon=True)
            self._ws_thread.start()
            while self._running:
                await asyncio.sleep(1)
            return

        # webhook 模式
        self._app = web.Application()
        self._app.router.add_post("/", self._handle_webhook)
        self._app.router.add_post("/feishu/event", self._handle_webhook)

        self._runner = web.AppRunner(self._app)
        await self._runner.setup()
        self._site = web.TCPSite(
            self._runner,
            host="0.0.0.0",
            port=self.config.webhook_port,
        )
        await self._site.start()
        logger.info(
            f"Feishu webhook listening on 0.0.0.0:{self.config.webhook_port} "
            "(set this URL in Feishu console)"
        )

        while self._running:
            await asyncio.sleep(1)

    async def stop(self) -> None:
        """停止 HTTP 或长连接。"""
        self._running = False
        self._loop = None
        if self._site:
            await self._site.stop()
        if self._runner:
            await self._runner.cleanup()
        self._site = None
        self._runner = None
        self._app = None
        self._ws_thread = None

    async def send(self, msg: OutboundMessage) -> None:
        """通过飞书 Open API 发送消息。"""
        try:
            token = await self._get_tenant_access_token()
        except Exception as e:
            logger.error(f"Feishu get token failed: {e}")
            return

        # 发送文本消息到 chat
        # https://open.feishu.cn/document/uAjLw4CM/ukTMukTMukTM/reference/im-v1/message/create
        payload = {
            "receive_id": msg.chat_id,
            "msg_type": "text",
            "content": json.dumps({"text": msg.content}),
        }
        async with httpx.AsyncClient() as client:
            r = await client.post(
                f"{FEISHU_API_BASE}/im/v1/messages",
                params={"receive_id_type": "chat_id"},
                headers={
                    "Authorization": f"Bearer {token}",
                    "Content-Type": "application/json; charset=utf-8",
                },
                json=payload,
            )
            if r.status_code != 200:
                logger.error(f"Feishu send message failed: {r.status_code} {r.text}")
                return
            data = r.json()
            if data.get("code") != 0:
                logger.error(f"Feishu send message error: {data}")
                return
            logger.debug(f"Feishu message sent to {msg.chat_id}")
