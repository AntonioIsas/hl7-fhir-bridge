"""HL7 v2 acknowledgments (original mode).

Expected behaviour: ``tests/spec/test_ack.py``.

This module only builds the ACK. Choosing the code, and when to send it, belongs to the listener.

"""

from enum import StrEnum

import hl7


class AckCode(StrEnum):
    """MSA-1 values for original-mode acknowledgment (HL7 table 0008)."""

    AA = "AA"
    AE = "AE"
    AR = "AR"


def build_ack(message: bytes, code: AckCode, error: hl7.ack.AckError | None = None) -> bytes:
    """Build the unframed ACK for an inbound message, in the encoding the message was read with.

    ``error`` is reported in an ERR segment.

    Raises ``hl7.ParseException`` if the message doesn't start with a valid header, and ``KeyError``
    if it starts with a batch header (FHS or BHS) and has no MSH. For both, reply with
    ``build_unreadable_ack`` instead.
    """
    encoding = "utf-8"
    try:
        hl7_msg = hl7.parse(message, encoding=encoding)
    except UnicodeDecodeError:
        encoding = "latin-1"
        hl7_msg = hl7.parse(message, encoding=encoding)

    ack = hl7_msg.create_ack(code, error=error)
    return str(ack).encode(encoding)


def build_unreadable_ack() -> bytes:
    """Build the unframed AR for a message whose MSH can't be read.

    It takes no input, so it can't echo anything from the message, and MSA-2 is empty because there
    is no control ID. The listener should close the connection after sending it (ADR 0001).
    """
    generic_MSH = b"MSH|^~\\&|||FHIR_BRIDGE|BRIDGE_FAC|||||P|2.5"
    error = hl7.ack.AckError(
        hl7.ack.ErrorCode.SEGMENT_SEQUENCE_ERROR,
        location=hl7.ack.Accessor("MSH"),
        text="Unreadable MSH segment",
    )
    return build_ack(generic_MSH, AckCode.AR, error=error)
