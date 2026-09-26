# Changelog

## 0.2.0

- `call(command, args)` on `RebindRemote` and `AsyncRebindRemote` sends any
  server command, including those without a typed method.
- An RPC in flight when the connection drops now raises `ConnectionError`
  instead of `KeyError` (sync client).
- Caller arguments can no longer override a request's `t` or `id`, and a reply
  with a non-integer id no longer stops the reader.

## 0.1.0

Initial release. Sync `RebindRemote` and async `AsyncRebindRemote` clients.
Full protocol v1.0 coverage: HID writes, all RPCs, push event streams,
auto-reconnect, context manager support.
