"""TCP listener: read frames, hand each message to Kafka, reply with an ACK.

When to ACK, and what to reply in each case, is decided in
``docs/adr/0001-when-to-ack.md``; the concurrency model, in ``docs/adr/0003-asyncio-listener.md``.
Expected behaviour: ``tests/spec/test_listener.py``.

Open questions:
- Connection limits.
"""

import asyncio
from collections.abc import Awaitable, Callable

from hl7.ack import AckCode, AckError, ErrorCode

from hl7_fhir_bridge.ack import build_ack, build_unreadable_ack
from hl7_fhir_bridge.header import UnreadableHeaderError, read_header
from hl7_fhir_bridge.producer import StoreError


async def process_message(
    message: bytes, store_message: Callable[[bytes], Awaitable[None]], timeout_seconds: float
) -> tuple[bytes, bool]:
    """Returns the ACK, and whether to close the connection after sending it."""

    try:
        header = read_header(message)
    except UnreadableHeaderError:
        return build_unreadable_ack(), True

    error: AckError | None = None
    if not header.control_id:
        error = AckError(
            code=ErrorCode.REQUIRED_FIELD_MISSING,
            location="MSH-10",
            text="Missing control id MSH-10",
        )

    elif header.processing_id not in ["T", "P"]:
        error = AckError(
            code=ErrorCode.UNSUPPORTED_PROCESSING_ID,
            location="MSH-11",
            text=ErrorCode.UNSUPPORTED_PROCESSING_ID.text,
        )
    elif header.version not in ["2.5", "2.5.1"]:
        error = AckError(
            code=ErrorCode.UNSUPPORTED_VERSION_ID,
            location="MSH-12",
            text=ErrorCode.UNSUPPORTED_VERSION_ID.text,
        )
    elif header.message_type != "ADT":
        error = AckError(
            code=ErrorCode.UNSUPPORTED_MESSAGE_TYPE,
            location="MSH-9.1",
            text=ErrorCode.UNSUPPORTED_MESSAGE_TYPE.text,
        )

    elif header.trigger_event not in ["A01", "A03", "A08"]:
        error = AckError(
            code=ErrorCode.UNSUPPORTED_EVENT_CODE,
            location="MSH-9.2",
            text=ErrorCode.UNSUPPORTED_EVENT_CODE.text,
        )

    if not error:
        try:
            async with asyncio.timeout(timeout_seconds):
                await store_message(message)
        except (TimeoutError, StoreError):
            error = AckError(
                code=ErrorCode.APPLICATION_INTERNAL_ERROR,
                text=ErrorCode.APPLICATION_INTERNAL_ERROR.text,
            )

    if error:
        return build_ack(
            message,
            AckCode.AR,
            error,
        ), False

    return build_ack(message, AckCode.AA), False
