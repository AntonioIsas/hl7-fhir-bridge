"""Read the MSH fields the listener needs before it can store or reject a message.

Expected behaviour: ``tests/spec/test_header.py``.
"""

from dataclasses import dataclass

import hl7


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

    msh = message.lstrip(b"\r\n").split(b"\r", 1)[0]
    try:
        hl7_msg = hl7.parse(msh, encoding="latin-1")
        hl7_msg.segment("MSH")
    except (hl7.ParseException, KeyError) as err:
        raise UnreadableHeaderError("no readable MSH") from err

    try:
        # the library raises IndexError when MSH-9 has a single component,
        # but returns "" for missing fields.
        trigger_event = hl7_msg["MSH-9.2"]
    except IndexError:
        trigger_event = ""
    return Header(
        hl7_msg["MSH-9.1"],
        trigger_event,
        hl7_msg["MSH-10"].strip(),
        hl7_msg["MSH-11"],
        hl7_msg["MSH-12"],
    )
