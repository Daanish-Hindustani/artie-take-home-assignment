"""Domain errors raised by the queue engine."""


class QueueError(Exception):
    """Base class for expected queue errors."""

    code = "queue_error"


class ValidationError(QueueError):
    code = "validation_error"


class IdempotencyConflict(QueueError):
    code = "idempotency_conflict"


class MessageNotFound(QueueError):
    code = "message_not_found"


class InvalidReceiptHandle(QueueError):
    code = "invalid_receipt_handle"


class InvalidState(QueueError):
    code = "invalid_state"


class ReplayRangeExpired(QueueError):
    code = "replay_range_expired"
