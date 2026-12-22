"""Read the MSH fields the listener needs before it can store or reject a message.

Not started. Expected behaviour: ``tests/spec/test_header.py``.
"""

from dataclasses import dataclass


class UnreadableHeaderError(ValueError):
    """The message has no readable MSH. Reply with ``build_unreadable_ack`` and close (ADR 0001)."""


@dataclass(frozen=True)
class Header:
    """MSH fields as text. A field missing from the message is an empty string."""

    message_type: str  # MSH-9.1, e.g. "ADT"
    trigger_event: str  # MSH-9.2, e.g. "A01"
    control_id: str  # MSH-10
    processing_id: str  # MSH-11
    version: str  # MSH-12


def read_header(message: bytes) -> Header:
    """Read the MSH. It doesn't judge the values: accepting or rejecting belongs to the listener.

    Raises ``UnreadableHeaderError`` for every kind of unreadable header.
    """
    raise NotImplementedError
