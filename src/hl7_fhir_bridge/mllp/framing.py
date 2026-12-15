"""MLLP framing: ``<VT> payload <FS><CR>``.

Works on bytes only: no sockets, no HL7 parsing, no character decoding.

Expected behaviour: ``tests/spec/test_mllp_framing.py``.

Open questions (not covered by the spec tests):
- What happens to bytes that arrive outside a frame?
- What if a second <VT> arrives before the first frame is closed?
- What if <FS> is not followed by <CR>?
- How large can an unfinished frame grow before the peer is cut off?
"""


def frame(payload: bytes) -> bytes:
    """Wrap one message in an MLLP frame."""
    raise NotImplementedError


class MllpDecoder:
    """Incremental decoder for one TCP connection.

    TCP is a byte stream: a read can hold part of a frame, or several frames.
    """

    def feed(self, data: bytes) -> list[bytes]:
        """Consume bytes and return the payloads of any frames completed by them, in order."""
        raise NotImplementedError
