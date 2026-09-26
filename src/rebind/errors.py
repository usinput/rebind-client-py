class RebindError(Exception):
    """Base class for all rebind client errors."""


class ConnectionError(RebindError):
    """Raised when a connection cannot be established, is lost, or is closed
    while an RPC is pending."""


class TimeoutError(RebindError):
    """Raised when an RPC does not receive a response within the timeout."""


class ServerError(RebindError):
    """Raised when the server returns an error response to an RPC."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
