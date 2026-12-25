class WakeflowError(Exception):
    """Base class for expected application errors."""


class EventConflictError(WakeflowError):
    """An idempotency key was reused with different event content."""


class LeaseLostError(WakeflowError):
    """The current worker no longer owns the inbox lease."""
