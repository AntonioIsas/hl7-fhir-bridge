"""MLLP framing: ``<VT> payload <FS><CR>``.

Works on bytes only: no sockets, no HL7 parsing, no character decoding.
The listener enforces the size and time limits (ADR 0001).

Expected behaviour: ``tests/spec/test_mllp_framing.py``.
"""


def frame(payload: bytes) -> bytes:
    """Wrap one message in an MLLP frame."""
    return b"\x0b" + payload + b"\x1c\x0d"


class FramingError(ValueError):
    """A start marker arrived inside an unfinished frame.

    Close the connection and discard the decoder. Messages completed in the same
    read are lost; they were never acknowledged, so the sender should resend them.
    """

    pass


class MllpDecoder:
    """Incremental decoder for one TCP connection.

    TCP is a byte stream: a read can hold part of a frame, or several frames.
    """

    def __init__(self) -> None:
        self.current_msg = bytearray()
        self.msg_started = False

    def message_size(self) -> int:
        """Size of the unfinished message."""

        if self.current_msg.endswith(b"\x1c"):
            return len(self.current_msg) - 1
        return len(self.current_msg)

    def feed(self, data: bytes) -> list[bytes]:
        """Consume bytes and return the payloads of any frames completed by them, in order."""
        msg_list: list[bytes] = []

        for i in range(len(data)):
            byte = bytes([data[i]])

            if not self.msg_started and byte == b"\x0b":
                self.msg_started = True
                continue
            elif self.msg_started and byte == b"\x0b":
                raise FramingError("Start marker inside an unfinished frame")

            if self.msg_started:
                if byte == b"\x0d" and self.current_msg.endswith(b"\x1c"):
                    msg_list.append(bytes(self.current_msg[:-1]))
                    self.current_msg = bytearray()
                    self.msg_started = False
                    continue
                self.current_msg += byte

        return msg_list
