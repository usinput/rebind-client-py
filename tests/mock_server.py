"""In-process WebSocket mock server speaking the Rebind remote-access protocol.

Uses the websockets library's asyncio server. Provides just enough surface for
unit tests: handshake, RPC dispatch, event pushing, programmable drops.
"""

from __future__ import annotations

import asyncio
import json
import threading
from typing import Any

import websockets.asyncio.server
import websockets.asyncio.client


class MockServer:
    def __init__(
        self,
        *,
        token: str = "",
        reply_delay_ms: int = 0,
        ping_returns_error: bool = False,
    ) -> None:
        self._token = token
        self._reply_delay_ms = reply_delay_ms
        self._ping_returns_error = ping_returns_error

        self._clients: dict[
            websockets.asyncio.server.ServerConnection,
            dict[str, Any],
        ] = {}
        self._auth_count = 0
        self._subscribe_count = 0

        self._server: websockets.asyncio.server.Server | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._ready = threading.Event()

    @property
    def url(self) -> str:
        assert self._server is not None
        host, port = self._server.sockets[0].getsockname()[:2]
        return f"ws://{host}:{port}"

    @property
    def auth_count(self) -> int:
        return self._auth_count

    @property
    def subscribe_count(self) -> int:
        return self._subscribe_count

    def client_count(self) -> int:
        return len(self._clients)

    def start(self) -> None:
        """Start the server in a background thread."""
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()
        self._ready.wait(timeout=5)

    def stop(self) -> None:
        if self._loop and self._server:
            self._loop.call_soon_threadsafe(self._server.close)
        if self._thread:
            self._thread.join(timeout=2)

    def drop_connections(self) -> None:
        """Close all active connections — simulates a server crash."""
        if self._loop:
            async def _drop() -> None:
                for ws in list(self._clients.keys()):
                    await ws.close()
            asyncio.run_coroutine_threadsafe(_drop(), self._loop)

    def push_mouse(self, x: int, y: int) -> None:
        if self._loop:
            asyncio.run_coroutine_threadsafe(
                self._broadcast_to_subscribers("mouse", {"t": "mouse", "x": x, "y": y}),
                self._loop,
            )

    def push_window(self, win: dict[str, Any]) -> None:
        if self._loop:
            asyncio.run_coroutine_threadsafe(
                self._broadcast_to_subscribers("window", {"t": "window", "window": win}),
                self._loop,
            )

    def _run(self) -> None:
        self._loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self._loop)
        self._loop.run_until_complete(self._serve())

    async def _serve(self) -> None:
        async with websockets.asyncio.server.serve(
            self._handle, "127.0.0.1", 0
        ) as server:
            self._server = server
            self._ready.set()
            await server.serve_forever()

    async def _handle(
        self, ws: websockets.asyncio.server.ServerConnection
    ) -> None:
        state: dict[str, Any] = {"authed": False, "subscriptions": set()}
        self._clients[ws] = state

        # send hello banner
        await ws.send(json.dumps({
            "t": "hello",
            "protocol": "1.0.0",
            "auth_required": bool(self._token),
        }))

        try:
            async for raw in ws:
                try:
                    req = json.loads(raw)
                except Exception:
                    continue
                if not isinstance(req, dict):
                    continue
                await self._dispatch(ws, state, req)
        except Exception:
            pass
        finally:
            self._clients.pop(ws, None)

    async def _dispatch(
        self,
        ws: websockets.asyncio.server.ServerConnection,
        state: dict[str, Any],
        req: dict[str, Any],
    ) -> None:
        cmd = req.get("t", "")

        if self._reply_delay_ms > 0:
            await asyncio.sleep(self._reply_delay_ms / 1000)

        # auth gate
        if self._token and not state["authed"] and cmd not in ("auth", "hello"):
            await self._err(ws, req, "unauthenticated", "send auth first")
            return

        if cmd == "hello":
            await self._reply(ws, req, {"protocol": "1.0.0"})

        elif cmd == "auth":
            self._auth_count += 1
            if not self._token:
                state["authed"] = True
                await self._reply(ws, req, {"ok": True, "note": "no token required"})
            elif req.get("token") == self._token:
                state["authed"] = True
                await self._reply(ws, req, {"ok": True})
            else:
                await self._err(ws, req, "bad_token", "token does not match")

        elif cmd == "ping":
            if self._ping_returns_error:
                await self._err(ws, req, "simulated", "ping error for test")
            else:
                await self._reply(ws, req, {"pong": True, "time_ms": 1000})

        elif cmd == "screen.pixel":
            x, y = int(req.get("x", 0)), int(req.get("y", 0))
            if x < 0 or y < 0:
                await self._err(ws, req, "screen_error", "negative coordinates")
            else:
                await self._reply(ws, req, {"r": (x * y) & 0xFF, "g": x & 0xFF, "b": y & 0xFF})

        elif cmd == "screen.resolution":
            await self._reply(ws, req, {"width": 1920, "height": 1080})

        elif cmd == "system.mouse":
            await self._reply(ws, req, {"x": 100, "y": 200})

        elif cmd == "system.window":
            await self._reply(ws, req, {
                "window": {
                    "title": "Mock Window",
                    "process": "mock.exe",
                    "x": 0, "y": 0, "width": 800, "height": 600,
                }
            })

        elif cmd == "system.time":
            await self._reply(ws, req, {"time_ms": 1000})

        elif cmd == "input.keys":
            await self._reply(ws, req, {"keys": []})

        elif cmd == "input.is_down":
            await self._reply(ws, req, {"down": False})

        elif cmd == "input.modifiers":
            await self._reply(ws, req, {
                "modifiers": {"shift": False, "ctrl": False, "alt": False, "win": False}
            })

        elif cmd == "clipboard.get":
            await self._reply(ws, req, {"text": "mock clipboard"})

        elif cmd == "clipboard.set":
            await self._reply(ws, req, {"ok": True})

        elif cmd == "window.list":
            await self._reply(ws, req, {"windows": []})

        elif cmd == "window.find":
            await self._reply(ws, req, {"handle": None})

        elif cmd == "window.activate":
            await self._reply(ws, req, {"ok": True})

        elif cmd == "window.move":
            await self._reply(ws, req, {"ok": True})

        elif cmd == "subscribe":
            self._subscribe_count += 1
            events = req.get("events", [])
            for e in events:
                state["subscriptions"].add(e)
            await self._reply(ws, req, {"ok": True, "subscribed": events})

        elif cmd == "unsubscribe":
            events = req.get("events", [])
            for e in events:
                state["subscriptions"].discard(e)
            await self._reply(ws, req, {"ok": True})

        elif cmd in ("hid.down", "hid.up", "hid.press", "hid.type",
                     "hid.move", "hid.move_to", "hid.scroll"):
            # fire-and-forget: no reply
            pass

        else:
            await self._err(ws, req, "unknown_command", f"unknown command '{cmd}'")

    async def _reply(
        self,
        ws: websockets.asyncio.server.ServerConnection,
        req: dict[str, Any],
        payload: dict[str, Any],
    ) -> None:
        if req.get("id") is None:
            return
        await ws.send(json.dumps({"id": req["id"], **payload}))

    async def _err(
        self,
        ws: websockets.asyncio.server.ServerConnection,
        req: dict[str, Any],
        code: str,
        message: str,
    ) -> None:
        if req.get("id") is None:
            return
        await ws.send(json.dumps({"id": req["id"], "error": {"code": code, "message": message}}))

    async def _broadcast_to_subscribers(
        self, event: str, msg: dict[str, Any]
    ) -> None:
        payload = json.dumps(msg)
        for ws, state in list(self._clients.items()):
            if event in state["subscriptions"]:
                try:
                    await ws.send(payload)
                except Exception:
                    pass
