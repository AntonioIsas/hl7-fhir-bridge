"""HL7 v2 acknowledgments (original mode).

Expected behaviour: ``tests/spec/test_ack.py``.

This module only builds the ACK. Choosing the code, and when to send it, belongs to the listener.

Open questions (not covered by the spec tests):
- What can be sent back when the inbound message has no readable MSH?
- Where does the error detail go: MSA-3, ERR, or both? Can it leak PHI?
"""

from enum import StrEnum


class AckCode(StrEnum):
    """MSA-1 values for original-mode acknowledgment (HL7 table 0008)."""

    AA = "AA"
    AE = "AE"
    AR = "AR"


def build_ack(message: bytes, code: AckCode) -> bytes:
    """Build the unframed ACK for an inbound message."""
    raise NotImplementedError
