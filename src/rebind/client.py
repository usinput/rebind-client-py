"""Synchronous (blocking) Rebind remote access client.

Uses websocket-client for the underlying WebSocket connection. All public
methods block the calling thread. For asyncio pipelines use AsyncRebindRemote
from async_client.py instead.
"""

from __future__ import annotations

import json
import threading
import time
from collections.abc import Generator
from queue import Empty, Queue
from typing import Any

import websocket

from .errors import ConnectionError, ServerError, TimeoutError
from .types import InputState, Modifiers, Pixel, Point, Resolution, WindowInfo


class RebindRemote:
    """Blocking WebSocket client for the Rebind remote access protocol.

    Usage::

        with RebindRemote("ws://127.0.0.1:19561") as r:
            r.hid_move(30, -5)
            x, y = r.system_mouse()

    All RPC methods raise :class:`ConnectionError` if not connected,
    :class:`TimeoutError` if no reply arrives within ``timeout_ms``,
    or :class:`ServerError` if the server returns an error payload.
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

        self._ws: websocket.WebSocketApp | None = None
        self._ws_conn: websocket.WebSocket | None = None
        self._lock = threading.Lock()
        self._next_id = 1
        self._pending: dict[int, Queue[dict[str, Any]]] = {}
        self._connected = threading.Event()
        self._closed = False
        self._reconnect_attempt = 0

        # per-event-type queues for push subscriptions
        self._streams: dict[str, Queue[dict[str, Any]]] = {}
        self._stream_lock = threading.Lock()

        self._reader_thread: threading.Thread | None = None

    # ── lifecycle ──────────────────────────────────────────────────────────

    def connect(self) -> None:
        """Open the connection and authenticate. Blocks until ready."""
        if self._connected.is_set():
            return
        self._closed = False
        self._open_connection()

    def close(self) -> None:
        """Close the connection. Cancels pending RPCs and stops event streams."""
        self._closed = True
        self._connected.clear()
        if self._ws_conn:
            try:
                self._ws_conn.close()
            except Exception:
                pass
            self._ws_conn = None
        self._reject_pending(ConnectionError("client closed"))
        self._drain_streams()

    @property
    def connected(self) -> bool:
        return self._connected.is_set()

    def __enter__(self) -> RebindRemote:
        self.connect()
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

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

    # ── reads (blocking RPCs) ──────────────────────────────────────────────

    def screen_pixel(self, x: int, y: int) -> Pixel:
        r = self._rpc("screen.pixel", {"x": x, "y": y})
        return Pixel(r=int(r["r"]), g=int(r["g"]), b=int(r["b"]))

    def screen_resolution(self) -> Resolution:
        r = self._rpc("screen.resolution")
        return Resolution(width=int(r["width"]), height=int(r["height"]))

    def system_mouse(self) -> tuple[int, int]:
        r = self._rpc("system.mouse")
        return int(r["x"]), int(r["y"])

    def system_window(self) -> WindowInfo:
        r = self._rpc("system.window")
        w = r["window"]
        return WindowInfo(
            title=str(w["title"]),
            process=str(w["process"]),
            x=int(w["x"]),
            y=int(w["y"]),
            width=int(w["width"]),
            height=int(w["height"]),
        )

    def system_time(self) -> int:
        r = self._rpc("system.time")
        return int(r["time_ms"])

    def input_keys(self) -> list[str]:
        r = self._rpc("input.keys")
        return list(r["keys"])

    def input_is_down(self, code: str) -> bool:
        r = self._rpc("input.is_down", {"code": code})
        return bool(r["down"])

    def input_modifiers(self) -> Modifiers:
        r = self._rpc("input.modifiers")
        m = r["modifiers"]
        return Modifiers(
            shift=bool(m["shift"]),
            ctrl=bool(m["ctrl"]),
            alt=bool(m["alt"]),
            win=bool(m["win"]),
        )

    def clipboard_get(self) -> str:
        r = self._rpc("clipboard.get")
        return str(r["text"])

    def clipboard_set(self, text: str) -> None:
        self._rpc("clipboard.set", {"text": text})

    def window_list(self, filter: str | None = None) -> list[WindowInfo]:
        args: dict[str, Any] = {}
        if filter is not None:
            args["filter"] = filter
        r = self._rpc("window.list", args)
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

    def window_find(self, title: str) -> int | None:
        r = self._rpc("window.find", {"title": title})
        h = r["handle"]
        return int(h) if h is not None else None

    def window_activate(self, handle: int) -> None:
        self._rpc("window.activate", {"handle": handle})

    def window_move(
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
        self._rpc("window.move", args)

    def ping(self) -> int:
        r = self._rpc("ping")
        return int(r["time_ms"])

    def lua_exec(self, source: str) -> Any:
        r = self._rpc("lua.exec", {"source": source})
        return r.get("result")

    def call(self, command: str, args: dict[str, Any] | None = None) -> dict[str, Any]:
        """Send any server command and return its reply (without the id).

        Reaches commands without a typed method, e.g.
        ``r.call("hash.sha256", {"data": "hello"})["digest"]``.
        """
        return self._rpc(command, args)

    # ── event streams ──────────────────────────────────────────────────────

    def mouse_events(self) -> Generator[Point, None, None]:
        """Blocking generator yielding mouse position updates.

        Subscribes on first call, unsubscribes on return or break.
        Must be called from a non-IO thread (it blocks).
        """
        yield from self._iter_events("mouse", lambda e: Point(x=int(e["x"]), y=int(e["y"])))

    def window_events(self) -> Generator[WindowInfo, None, None]:
        """Blocking generator yielding foreground window changes."""
        def project(e: dict[str, Any]) -> WindowInfo:
            w = e["window"]
            return WindowInfo(
                title=str(w["title"]),
                process=str(w["process"]),
                x=int(w["x"]),
                y=int(w["y"]),
                width=int(w["width"]),
                height=int(w["height"]),
            )
        yield from self._iter_events("window", project)

    def input_events(self) -> Generator[InputState, None, None]:
        """Blocking generator yielding input state snapshots."""
        def project(e: dict[str, Any]) -> InputState:
            m = e["modifiers"]
            return InputState(
                keys=list(e["keys"]),
                modifiers=Modifiers(
                    shift=bool(m["shift"]),
                    ctrl=bool(m["ctrl"]),
                    alt=bool(m["alt"]),
                    win=bool(m["win"]),
                ),
            )
        yield from self._iter_events("input", project)

    # ── internals ──────────────────────────────────────────────────────────

    def _open_connection(self) -> None:
        ws = websocket.WebSocket()
        ws.connect(self.url)
        self._ws_conn = ws

        # read the server hello banner
        raw = ws.recv()
        banner = json.loads(raw)
        if banner.get("t") != "hello":
            raise ConnectionError(f"unexpected banner: {raw}")

        # authenticate if a token is configured
        if self._token:
            result = self._rpc_on(ws, "auth", {"token": self._token})
            if not result.get("ok"):
                raise ServerError("bad_token", "server rejected token")

        self._connected.set()
        self._reconnect_attempt = 0

        # start background reader thread
        t = threading.Thread(target=self._reader_loop, args=(ws,), daemon=True)
        t.start()
        self._reader_thread = t

    def _reader_loop(self, ws: websocket.WebSocket) -> None:
        """Runs in a background thread. Routes incoming frames to pending RPCs
        or event stream queues."""
        try:
            while True:
                try:
                    raw = ws.recv()
                except Exception:
                    break
                if not raw:
                    break
                try:
                    msg = json.loads(raw)
                except Exception:
                    continue

                if not isinstance(msg, dict):
                    continue

                # RPC response
                if type(msg.get("id")) is int:
                    rpc_id = msg["id"]
                    with self._lock:
                        q = self._pending.pop(rpc_id, None)
                    if q:
                        q.put(msg)
                    continue

                # push event
                t = msg.get("t")
                if t in ("mouse", "window", "input"):
                    with self._stream_lock:
                        q = self._streams.get(t)
                    if q:
                        q.put(msg)
        finally:
            self._connected.clear()
            self._reject_pending(ConnectionError("connection closed"))
            self._drain_streams()
            if not self._closed and self._auto_reconnect:
                self._schedule_reconnect()

    def _schedule_reconnect(self) -> None:
        self._reconnect_attempt += 1
        if self._reconnect_max_attempts is not None:
            if self._reconnect_attempt > self._reconnect_max_attempts:
                return

        delay_ms = min(
            self._reconnect_delay_ms * (2 ** (self._reconnect_attempt - 1)),
            self._reconnect_max_delay_ms,
        )

        def _attempt() -> None:
            time.sleep(delay_ms / 1000)
            if self._closed:
                return
            try:
                self._open_connection()
                # re-subscribe to any active event streams
                with self._stream_lock:
                    active = list(self._streams.keys())
                if active:
                    self._rpc("subscribe", {"events": active})
            except Exception:
                if not self._closed and self._auto_reconnect:
                    self._schedule_reconnect()

        threading.Thread(target=_attempt, daemon=True).start()

    def _send_one_shot(self, command: str, fields: dict[str, Any] | None = None) -> None:
        if not self._connected.is_set() or self._ws_conn is None:
            raise ConnectionError("not connected")
        msg: dict[str, Any] = {**(fields or {}), "t": command}
        with self._lock:
            self._ws_conn.send(json.dumps(msg))

    def _rpc(self, command: str, fields: dict[str, Any] | None = None) -> dict[str, Any]:
        if not self._connected.is_set() or self._ws_conn is None:
            raise ConnectionError("not connected")
        return self._rpc_on(self._ws_conn, command, fields)

    def _rpc_on(
        self,
        ws: websocket.WebSocket,
        command: str,
        fields: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Send an RPC on a specific WebSocket instance and wait for reply.
        Used during handshake before the reader thread is started."""
        with self._lock:
            rpc_id = self._next_id
            self._next_id += 1
            q: Queue[dict[str, Any]] = Queue()
            # only register in self._pending if the reader thread is running
            if self._connected.is_set():
                self._pending[rpc_id] = q

        # t and id go last so caller args can never override them
        msg: dict[str, Any] = {**(fields or {}), "t": command, "id": rpc_id}
        ws.send(json.dumps(msg))

        if not self._connected.is_set():
            # reader not running yet — recv synchronously
            deadline = time.monotonic() + self._timeout_ms / 1000
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(f"RPC '{command}' timed out")
                ws.settimeout(remaining)
                try:
                    raw = ws.recv()
                except websocket.WebSocketTimeoutException:
                    raise TimeoutError(f"RPC '{command}' timed out")
                try:
                    resp = json.loads(raw)
                except Exception:
                    continue
                if isinstance(resp, dict) and resp.get("id") == rpc_id:
                    return self._unwrap(command, resp)
                # route non-matching frames (shouldn't happen during handshake)
        else:
            # reader thread is running — wait on the queue
            try:
                resp = q.get(timeout=self._timeout_ms / 1000)
            except Empty:
                with self._lock:
                    self._pending.pop(rpc_id, None)
                raise TimeoutError(f"RPC '{command}' timed out after {self._timeout_ms}ms")
            return self._unwrap(command, resp)

    def _unwrap(self, command: str, resp: dict[str, Any]) -> dict[str, Any]:
        if "__error__" in resp:
            raise ConnectionError(resp["__error__"])
        if "error" in resp and resp["error"]:
            e = resp["error"]
            raise ServerError(str(e.get("code", "unknown")), str(e.get("message", "")))
        result = {k: v for k, v in resp.items() if k != "id"}
        return result

    def _reject_pending(self, err: ConnectionError) -> None:
        with self._lock:
            pending = list(self._pending.values())
            self._pending.clear()
        for q in pending:
            q.put({"__error__": str(err)})

    def _drain_streams(self) -> None:
        with self._stream_lock:
            for q in self._streams.values():
                # sentinel None signals the generator to stop
                q.put(None)  # type: ignore[arg-type]

    def _iter_events(
        self,
        name: str,
        project: Any,
    ) -> Generator[Any, None, None]:
        q: Queue[dict[str, Any] | None] = Queue()
        with self._stream_lock:
            self._streams[name] = q

        try:
            self._rpc("subscribe", {"events": [name]})
            while True:
                item = q.get()
                if item is None:
                    # connection closed or client.close() called
                    return
                yield project(item)
        finally:
            with self._stream_lock:
                self._streams.pop(name, None)
            if self._connected.is_set():
                try:
                    self._rpc("unsubscribe", {"events": [name]})
                except Exception:
                    pass
