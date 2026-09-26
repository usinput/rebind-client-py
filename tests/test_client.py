"""Tests for the sync RebindRemote client."""

import time

import pytest

from rebind import (
    ConnectionError,
    RebindRemote,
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


@pytest.fixture
def client(server):
    c = RebindRemote(server.url, auto_reconnect=False)
    c.connect()
    yield c
    c.close()


# ── connection lifecycle ───────────────────────────────────────────────────────


def test_connect_is_idempotent(server):
    c = RebindRemote(server.url, auto_reconnect=False)
    c.connect()
    c.connect()  # no-op
    assert c.connected
    c.close()


def test_close_disconnects(server):
    c = RebindRemote(server.url, auto_reconnect=False)
    c.connect()
    c.close()
    assert not c.connected


def test_context_manager(server):
    with RebindRemote(server.url, auto_reconnect=False) as c:
        assert c.connected
    assert not c.connected


def test_auth_success(server):
    s = MockServer(token="secret")
    s.start()
    try:
        c = RebindRemote(s.url, token="secret", auto_reconnect=False)
        c.connect()
        assert c.connected
        assert s.auth_count == 1
        c.close()
    finally:
        s.stop()


def test_auth_failure_raises(server):
    s = MockServer(token="secret")
    s.start()
    try:
        c = RebindRemote(s.url, token="wrong", auto_reconnect=False)
        with pytest.raises(ServerError) as exc_info:
            c.connect()
        assert exc_info.value.code == "bad_token"
    finally:
        s.stop()


# ── RPCs ───────────────────────────────────────────────────────────────────────


def test_ping(client):
    ms = client.ping()
    assert isinstance(ms, int)
    assert ms > 0


def test_screen_pixel(client):
    px = client.screen_pixel(10, 20)
    assert px.r == (10 * 20) & 0xFF
    assert px.g == 10
    assert px.b == 20


def test_screen_resolution(client):
    res = client.screen_resolution()
    assert res.width == 1920
    assert res.height == 1080


def test_system_mouse(client):
    x, y = client.system_mouse()
    assert x == 100
    assert y == 200


def test_system_window(client):
    win = client.system_window()
    assert win.title == "Mock Window"
    assert win.process == "mock.exe"


def test_input_keys(client):
    keys = client.input_keys()
    assert isinstance(keys, list)


def test_input_is_down(client):
    assert client.input_is_down("A") is False


def test_input_modifiers(client):
    mods = client.input_modifiers()
    assert mods.shift is False
    assert mods.ctrl is False


def test_clipboard_get(client):
    text = client.clipboard_get()
    assert text == "mock clipboard"


def test_clipboard_set(client):
    client.clipboard_set("hello\n雪")
    assert client.clipboard_get() == "hello\n雪"


def test_window_list(client):
    windows = client.window_list()
    assert isinstance(windows, list)


def test_window_find_returns_none(client):
    handle = client.window_find("Nonexistent")
    assert handle is None


def test_server_error_raises(client):
    with pytest.raises(ServerError) as exc_info:
        client.screen_pixel(-1, -1)
    assert exc_info.value.code == "screen_error"


def test_rpc_on_disconnected_raises(server):
    c = RebindRemote(server.url, auto_reconnect=False)
    with pytest.raises(ConnectionError):
        c.ping()


def test_timeout_raises(server):
    s = MockServer(reply_delay_ms=500)
    s.start()
    try:
        c = RebindRemote(s.url, timeout_ms=50, auto_reconnect=False)
        c.connect()
        with pytest.raises(TimeoutError):
            c.ping()
        c.close()
    finally:
        s.stop()


# ── HID fire-and-forget ────────────────────────────────────────────────────────


def test_hid_methods_send_exact_frames(client, server):
    client.hid_down("A")
    client.hid_up("A")
    client.hid_press("A", hold_ms=10)
    client.hid_type("hello")
    client.hid_move(10, 20)
    client.hid_move_to(100, 200)
    client.hid_scroll(3)
    client.ping()  # ordered RPC barrier: all preceding frames reached the server
    assert server.hid_frames == [
        {"t": "hid.down", "code": "A"},
        {"t": "hid.up", "code": "A"},
        {"t": "hid.press", "code": "A", "hold_ms": 10},
        {"t": "hid.type", "text": "hello"},
        {"t": "hid.move", "dx": 10, "dy": 20},
        {"t": "hid.move_to", "x": 100, "y": 200},
        {"t": "hid.scroll", "delta": 3},
    ]


def test_hid_on_disconnected_raises(server):
    c = RebindRemote(server.url, auto_reconnect=False)
    with pytest.raises(ConnectionError):
        c.hid_move(10, 20)


# ── auto-reconnect ─────────────────────────────────────────────────────────────


def _wait_for(pred, timeout=3.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return
        time.sleep(0.02)
    raise AssertionError("wait_for timed out")


def test_auto_reconnect(server):
    c = RebindRemote(server.url, auto_reconnect=True, reconnect_delay_ms=20)
    c.connect()
    assert c.connected

    server.drop_connections()
    _wait_for(lambda: server.connection_count >= 2)
    _wait_for(lambda: c.connected)
    assert c.connected
    c.close()


def test_auto_reconnect_reauths(server):
    s = MockServer(token="secret")
    s.start()
    try:
        c = RebindRemote(s.url, token="secret", auto_reconnect=True, reconnect_delay_ms=20)
        c.connect()
        assert s.auth_count == 1

        s.drop_connections()
        _wait_for(lambda: s.auth_count == 2)
        c.close()
    finally:
        s.stop()


def test_no_reconnect_when_disabled(server):
    c = RebindRemote(server.url, auto_reconnect=False)
    c.connect()
    server.drop_connections()
    _wait_for(lambda: not c.connected)
    time.sleep(0.2)
    assert not c.connected


# ── event streams ──────────────────────────────────────────────────────────────


def test_mouse_events_stream(server):
    import threading

    c = RebindRemote(server.url, auto_reconnect=False)
    c.connect()

    received = []

    def consume():
        for pos in c.mouse_events():
            received.append(pos)
            if len(received) >= 3:
                break

    t = threading.Thread(target=consume, daemon=True)
    t.start()

    # wait for subscribe to register
    _wait_for(lambda: server.subscribe_count >= 1)

    server.push_mouse(1, 2)
    server.push_mouse(3, 4)
    server.push_mouse(5, 6)

    t.join(timeout=3)
    assert len(received) == 3
    assert received[0].x == 1 and received[0].y == 2
    assert received[1].x == 3 and received[1].y == 4
    assert received[2].x == 5 and received[2].y == 6
    c.close()


def test_event_stream_stops_on_close(server):
    import threading

    c = RebindRemote(server.url, auto_reconnect=False)
    c.connect()

    finished = threading.Event()

    def consume():
        for _ in c.mouse_events():
            pass
        finished.set()

    t = threading.Thread(target=consume, daemon=True)
    t.start()

    _wait_for(lambda: server.subscribe_count >= 1)
    c.close()
    assert finished.wait(timeout=2)


# ── generic call ───────────────────────────────────────────────────────────────


def test_call_returns_reply(client):
    assert client.call("system.time")["time_ms"] == 1000


def test_call_args_cannot_override_command_or_id(client):
    assert client.call("ping", {"t": "bogus", "id": "x"})["pong"] is True


def test_rpc_in_flight_raises_connection_error_on_drop():
    import threading

    s = MockServer(reply_delay_ms=500)
    s.start()
    try:
        c = RebindRemote(s.url, auto_reconnect=False)
        c.connect()
        threading.Timer(0.1, s.drop_connections).start()
        with pytest.raises(ConnectionError):
            c.ping()
        c.close()
    finally:
        s.stop()
