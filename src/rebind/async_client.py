"""Async (asyncio) Rebind remote access client.

Uses websockets for the underlying WebSocket connection. All public
methods are coroutines. For synchronous/blocking use, see RebindRemote
in client.py instead.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncGenerator
from typing import Any

import websockets
import websockets.asyncio.client

from .errors import ConnectionError, ServerError, TimeoutError
from .types import InputState, Modifiers, Pixel, Point, Resolution, WindowInfo


class AsyncRebindRemote:
    """Async WebSocket client for the Rebind remote access protocol.

    Usage::

        async with AsyncRebindRemote("ws://127.0.0.1:19561") as r:
            r.hid_move(30, -5)
            x, y = await r.system_mouse()
            async for pos in r.mouse_events():
                print(pos.x, pos.y)
    """

    def __init__(
        self,
        url: str,
        *,
        token: str = "",
        timeout_ms: int = 5000,
        auto_reconnect: bool = True,
        reconnect_delay_ms: int = 100,
        reconnect_max_delay_ms: int = 10000,
        reconnect_max_attempts: int | None = None,
    ) -> None:
        self.url = url
        self._token = token
        self._timeout_ms = timeout_ms
        self._auto_reconnect = auto_reconnect
        self._reconnect_delay_ms = reconnect_delay_ms
        self._reconnect_max_delay_ms = reconnect_max_delay_ms
        self._reconnect_max_attempts = reconnect_max_attempts

        self._ws: websockets.asyncio.client.ClientConnection | None = None
        self._next_id = 1
        self._pending: dict[int, asyncio.Future[dict[str, Any]]] = {}
        self._streams: dict[str, asyncio.Queue[dict[str, Any] | None]] = {}
        self._reader_task: asyncio.Task[None] | None = None
        self._connected = False
        self._closed = False
        self._reconnect_attempt = 0

    # ── lifecycle ──────────────────────────────────────────────────────────

    async def connect(self) -> None:
        if self._connected:
            return
        self._closed = False
        await self._open_connection()

    @property
    def connected(self) -> bool:
        return self._connected

    async def close(self) -> None:
        self._closed = True
        self._connected = False
        if self._reader_task:
            self._reader_task.cancel()
            try:
                await self._reader_task
            except (asyncio.CancelledError, Exception):
                pass
        if self._ws:
            await self._ws.close()
            self._ws = None
        self._reject_pending(ConnectionError("client closed"))
        self._drain_streams()

    async def __aenter__(self) -> AsyncRebindRemote:
        await self.connect()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    # ── HID writes (fire-and-forget) ───────────────────────────────────────

    def hid_down(self, code: str) -> None:
        self._send_one_shot("hid.down", {"code": code})

    def hid_up(self, code: str) -> None:
        self._send_one_shot("hid.up", {"code": code})

    def hid_press(self, code: str, hold_ms: int = 20) -> None:
        self._send_one_shot("hid.press", {"code": code, "hold_ms": hold_ms})

    def hid_type(self, text: str) -> None:
        self._send_one_shot("hid.type", {"text": text})

    def hid_move(self, dx: int, dy: int) -> None:
        self._send_one_shot("hid.move", {"dx": dx, "dy": dy})

    def hid_move_to(self, x: int, y: int) -> None:
        self._send_one_shot("hid.move_to", {"x": x, "y": y})

    def hid_scroll(self, delta: int) -> None:
        self._send_one_shot("hid.scroll", {"delta": delta})

    # ── reads (async RPCs) ─────────────────────────────────────────────────

    async def screen_pixel(self, x: int, y: int) -> Pixel:
        r = await self._rpc("screen.pixel", {"x": x, "y": y})
        return Pixel(r=int(r["r"]), g=int(r["g"]), b=int(r["b"]))

    async def screen_resolution(self) -> Resolution:
        r = await self._rpc("screen.resolution")
        return Resolution(width=int(r["width"]), height=int(r["height"]))

    async def system_mouse(self) -> tuple[int, int]:
        r = await self._rpc("system.mouse")
        return int(r["x"]), int(r["y"])

    async def system_window(self) -> WindowInfo:
        r = await self._rpc("system.window")
        w = r["window"]
        return WindowInfo(
            title=str(w["title"]),
            process=str(w["process"]),
            x=int(w["x"]),
            y=int(w["y"]),
            width=int(w["width"]),
            height=int(w["height"]),
        )

    async def system_time(self) -> int:
        r = await self._rpc("system.time")
        return int(r["time_ms"])

    async def input_keys(self) -> list[str]:
        r = await self._rpc("input.keys")
        return list(r["keys"])

    async def input_is_down(self, code: str) -> bool:
        r = await self._rpc("input.is_down", {"code": code})
        return bool(r["down"])

    async def input_modifiers(self) -> Modifiers:
        r = await self._rpc("input.modifiers")
        m = r["modifiers"]
        return Modifiers(
            shift=bool(m["shift"]),
            ctrl=bool(m["ctrl"]),
            alt=bool(m["alt"]),
            win=bool(m["win"]),
        )

    async def clipboard_get(self) -> str:
        r = await self._rpc("clipboard.get")
        return str(r["text"])

    async def clipboard_set(self, text: str) -> None:
        await self._rpc("clipboard.set", {"text": text})

    async def window_list(self, filter: str | None = None) -> list[WindowInfo]:
        args: dict[str, Any] = {}
        if filter is not None:
            args["filter"] = filter
        r = await self._rpc("window.list", args)
        return [
            WindowInfo(
                title=str(w["title"]),
                process=str(w["process"]),
                x=int(w["x"]),
                y=int(w["y"]),
                width=int(w["width"]),
                height=int(w["height"]),
            )
            for w in r["windows"]
        ]

    async def window_find(self, title: str) -> int | None:
        r = await self._rpc("window.find", {"title": title})
        h = r["handle"]
        return int(h) if h is not None else None

    async def window_activate(self, handle: int) -> None:
        await self._rpc("window.activate", {"handle": handle})

    async def window_move(
        self,
        handle: int,
        *,
        x: int | None = None,
        y: int | None = None,
        width: int | None = None,
        height: int | None = None,
    ) -> None:
        args: dict[str, Any] = {"handle": handle}
        if x is not None:
            args["x"] = x
        if y is not None:
            args["y"] = y
        if width is not None:
            args["width"] = width
        if height is not None:
            args["height"] = height
        await self._rpc("window.move", args)

    async def ping(self) -> int:
        r = await self._rpc("ping")
        return int(r["time_ms"])

    async def lua_exec(self, source: str) -> Any:
        r = await self._rpc("lua.exec", {"source": source})
        return r.get("result")

    async def call(
        self, command: str, args: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        """Send any server command and return its reply (without the id)."""
        return await self._rpc(command, args)

    # ── event streams ──────────────────────────────────────────────────────

    async def mouse_events(self) -> AsyncGenerator[Point, None]:
        async for item in self._iter_events("mouse"):
            yield Point(x=int(item["x"]), y=int(item["y"]))

    async def window_events(self) -> AsyncGenerator[WindowInfo, None]:
        async for item in self._iter_events("window"):
            w = item["window"]
            yield WindowInfo(
                title=str(w["title"]),
                process=str(w["process"]),
                x=int(w["x"]),
                y=int(w["y"]),
                width=int(w["width"]),
                height=int(w["height"]),
            )

    async def input_events(self) -> AsyncGenerator[InputState, None]:
        async for item in self._iter_events("input"):
            m = item["modifiers"]
            yield InputState(
                keys=list(item["keys"]),
                modifiers=Modifiers(
                    shift=bool(m["shift"]),
                    ctrl=bool(m["ctrl"]),
                    alt=bool(m["alt"]),
                    win=bool(m["win"]),
                ),
            )

    # ── internals ──────────────────────────────────────────────────────────

    async def _open_connection(self) -> None:
        ws = await websockets.asyncio.client.connect(self.url)
        self._ws = ws

        # read the server hello banner
        raw = await ws.recv()
        banner = json.loads(raw)
        if banner.get("t") != "hello":
            raise ConnectionError(f"unexpected banner: {raw}")

        # authenticate if a token is configured
        if self._token:
            result = await self._rpc_raw(ws, "auth", {"token": self._token})
            if not result.get("ok"):
                raise ServerError("bad_token", "server rejected token")

        self._connected = True
        self._reconnect_attempt = 0

        self._reader_task = asyncio.create_task(self._reader_loop(ws))

    async def _reader_loop(
        self, ws: websockets.asyncio.client.ClientConnection
    ) -> None:
        try:
            async for raw in ws:
                try:
                    msg = json.loads(raw)
                except Exception:
                    continue
                if not isinstance(msg, dict):
                    continue

                if type(msg.get("id")) is int:
                    rpc_id = msg["id"]
                    fut = self._pending.pop(rpc_id, None)
                    if fut and not fut.done():
                        fut.set_result(msg)
                    continue

                t = msg.get("t")
                if t in ("mouse", "window", "input"):
                    q = self._streams.get(t)
                    if q:
                        await q.put(msg)
        except Exception:
            pass
        finally:
            self._connected = False
            self._reject_pending(ConnectionError("connection closed"))
            self._drain_streams()
            if not self._closed and self._auto_reconnect:
                asyncio.create_task(self._reconnect())

    async def _reconnect(self) -> None:
        self._reconnect_attempt += 1
        if self._reconnect_max_attempts is not None:
            if self._reconnect_attempt > self._reconnect_max_attempts:
                return

        delay_ms = min(
            self._reconnect_delay_ms * (2 ** (self._reconnect_attempt - 1)),
            self._reconnect_max_delay_ms,
        )
        await asyncio.sleep(delay_ms / 1000)
        if self._closed:
            return
        try:
            await self._open_connection()
            active = list(self._streams.keys())
            if active:
                await self._rpc("subscribe", {"events": active})
        except Exception:
            if not self._closed and self._auto_reconnect:
                asyncio.create_task(self._reconnect())

    def _send_one_shot(self, command: str, fields: dict[str, Any] | None = None) -> None:
        if not self._connected or self._ws is None:
            raise ConnectionError("not connected")
        msg: dict[str, Any] = {**(fields or {}), "t": command}
        # fire-and-forget via create_task from within the event loop
        try:
            loop = asyncio.get_running_loop()
            loop.create_task(self._ws.send(json.dumps(msg)))
        except RuntimeError:
            pass

    async def _rpc(
        self, command: str, fields: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        if not self._connected or self._ws is None:
            raise ConnectionError("not connected")
        return await self._rpc_raw(self._ws, command, fields)

    async def _rpc_raw(
        self,
        ws: websockets.asyncio.client.ClientConnection,
        command: str,
        fields: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Send an RPC and wait for its reply.

        During handshake (before the reader task is running) we recv directly
        on the socket. After the reader task is running we use a Future that
        the reader resolves.
        """
        rpc_id = self._next_id
        self._next_id += 1
        # t and id go last so caller args can never override them
        msg: dict[str, Any] = {**(fields or {}), "t": command, "id": rpc_id}

        reader_running = self._reader_task is not None and not self._reader_task.done()

        if reader_running:
            loop = asyncio.get_running_loop()
            fut: asyncio.Future[dict[str, Any]] = loop.create_future()
            self._pending[rpc_id] = fut
            await ws.send(json.dumps(msg))
            try:
                resp = await asyncio.wait_for(fut, timeout=self._timeout_ms / 1000)
            except asyncio.TimeoutError:
                self._pending.pop(rpc_id, None)
                raise TimeoutError(f"RPC '{command}' timed out after {self._timeout_ms}ms")
        else:
            # handshake path: recv synchronously, skipping any frames that
            # don't match our id (shouldn't happen, but be safe)
            await ws.send(json.dumps(msg))
            deadline = asyncio.get_event_loop().time() + self._timeout_ms / 1000
            while True:
                remaining = deadline - asyncio.get_event_loop().time()
                if remaining <= 0:
                    raise TimeoutError(f"RPC '{command}' timed out after {self._timeout_ms}ms")
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
                except asyncio.TimeoutError:
                    raise TimeoutError(f"RPC '{command}' timed out after {self._timeout_ms}ms")
                try:
                    resp = json.loads(raw)
                except Exception:
                    continue
                if isinstance(resp, dict) and resp.get("id") == rpc_id:
                    break

        return self._unwrap(command, resp)

    def _unwrap(self, command: str, resp: dict[str, Any]) -> dict[str, Any]:
        if "error" in resp and resp["error"]:
            e = resp["error"]
            raise ServerError(str(e.get("code", "unknown")), str(e.get("message", "")))
        return {k: v for k, v in resp.items() if k != "id"}

    def _reject_pending(self, err: ConnectionError) -> None:
        for fut in self._pending.values():
            if not fut.done():
                fut.set_exception(err)
        self._pending.clear()

    def _drain_streams(self) -> None:
        for q in self._streams.values():
            try:
                q.put_nowait(None)
            except Exception:
                pass

    async def _iter_events(self, name: str) -> AsyncGenerator[dict[str, Any], None]:
        q: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()
        self._streams[name] = q
        try:
            await self._rpc("subscribe", {"events": [name]})
            while True:
                item = await q.get()
                if item is None:
                    return
                yield item
        finally:
            self._streams.pop(name, None)
            if self._connected:
                try:
                    await self._rpc("unsubscribe", {"events": [name]})
                except Exception:
                    pass
