"""Tests for the async AsyncRebindRemote client."""

import asyncio

import pytest
import pytest_asyncio

from rebind import (
    AsyncRebindRemote,
    ConnectionError,
    ServerError,
    TimeoutError,
)
from tests.mock_server import MockServer


@pytest.fixture
def server():
    s = MockServer()
    s.start()
    yield s
    s.stop()


@pytest_asyncio.fixture
async def client(server):
    c = AsyncRebindRemote(server.url, auto_reconnect=False)
    await c.connect()
    yield c
    await c.close()


# ── connection lifecycle ───────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_context_manager(server):
    async with AsyncRebindRemote(server.url, auto_reconnect=False) as c:
        assert c.connected
    assert not c.connected


@pytest.mark.asyncio
async def test_auth_success(server):
    s = MockServer(token="secret")
    s.start()
    try:
        async with AsyncRebindRemote(s.url, token="secret", auto_reconnect=False) as c:
            assert c.connected
            assert s.auth_count == 1
    finally:
        s.stop()


@pytest.mark.asyncio
async def test_auth_failure_raises(server):
    s = MockServer(token="secret")
    s.start()
    try:
        c = AsyncRebindRemote(s.url, token="wrong", auto_reconnect=False)
        with pytest.raises(ServerError) as exc_info:
            await c.connect()
        assert exc_info.value.code == "bad_token"
    finally:
        s.stop()


# ── RPCs ───────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_ping(client):
    ms = await client.ping()
    assert isinstance(ms, int)
    assert ms > 0


@pytest.mark.asyncio
async def test_screen_pixel(client):
    px = await client.screen_pixel(10, 20)
    assert px.r == (10 * 20) & 0xFF
    assert px.g == 10
    assert px.b == 20


@pytest.mark.asyncio
async def test_system_mouse(client):
    x, y = await client.system_mouse()
    assert x == 100
    assert y == 200


@pytest.mark.asyncio
async def test_system_window(client):
    win = await client.system_window()
    assert win.title == "Mock Window"


@pytest.mark.asyncio
async def test_clipboard_roundtrip(client):
    await client.clipboard_set("hello\n雪")
    text = await client.clipboard_get()
    assert text == "hello\n雪"


@pytest.mark.asyncio
async def test_server_error_raises(client):
    with pytest.raises(ServerError) as exc_info:
        await client.screen_pixel(-1, -1)
    assert exc_info.value.code == "screen_error"


@pytest.mark.asyncio
async def test_timeout_raises(server):
    s = MockServer(reply_delay_ms=500)
    s.start()
    try:
        c = AsyncRebindRemote(s.url, timeout_ms=50, auto_reconnect=False)
        await c.connect()
        with pytest.raises(TimeoutError):
            await c.ping()
        await c.close()
    finally:
        s.stop()


@pytest.mark.asyncio
async def test_rpc_on_disconnected_raises(server):
    c = AsyncRebindRemote(server.url, auto_reconnect=False)
    with pytest.raises(ConnectionError):
        await c.ping()


# ── HID fire-and-forget ────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_hid_methods_send_exact_frames(client, server):
    client.hid_down("A")
    client.hid_up("A")
    client.hid_press("A", hold_ms=10)
    client.hid_type("hello")
    client.hid_move(10, 20)
    client.hid_move_to(100, 200)
    client.hid_scroll(3)
    # Let queued one-shot sends run before the ordered RPC barrier.
    await asyncio.sleep(0)
    await client.ping()
    assert server.hid_frames == [
        {"t": "hid.down", "code": "A"},
        {"t": "hid.up", "code": "A"},
        {"t": "hid.press", "code": "A", "hold_ms": 10},
        {"t": "hid.type", "text": "hello"},
        {"t": "hid.move", "dx": 10, "dy": 20},
        {"t": "hid.move_to", "x": 100, "y": 200},
        {"t": "hid.scroll", "delta": 3},
    ]


# ── event streams ──────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_mouse_events_stream(server):
    async with AsyncRebindRemote(server.url, auto_reconnect=False) as c:
        received = []

        async def consume():
            async for pos in c.mouse_events():
                received.append(pos)
                if len(received) >= 3:
                    break

        task = asyncio.create_task(consume())

        # wait for subscription to register
        for _ in range(100):
            if server.subscribe_count >= 1:
                break
            await asyncio.sleep(0.02)

        server.push_mouse(1, 2)
        server.push_mouse(3, 4)
        server.push_mouse(5, 6)

        await asyncio.wait_for(task, timeout=3)
        assert len(received) == 3
        assert received[0].x == 1 and received[0].y == 2
        assert received[2].x == 5 and received[2].y == 6


@pytest.mark.asyncio
async def test_call_returns_reply(client):
    assert (await client.call("system.time"))["time_ms"] == 1000
