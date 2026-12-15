"""Spec for MLLP framing: ``<VT> payload <FS><CR>``."""

from collections.abc import Callable

import pytest

from hl7_fhir_bridge.mllp.framing import MllpDecoder, frame

VT = b"\x0b"
FS = b"\x1c"
CR = b"\x0d"

ONE = b"MSH|one\rPID|1\r"
TWO = b"MSH|two\rPID|2\r"


def test_frame_wraps_payload() -> None:
    assert frame(ONE) == VT + ONE + FS + CR


def test_decodes_a_complete_frame() -> None:
    # The payload is full of <CR>; only <FS><CR> ends the frame.
    assert MllpDecoder().feed(VT + ONE + FS + CR) == [ONE]


def test_real_message_round_trips(load_hl7: Callable[[str], bytes]) -> None:
    message = load_hl7("adt_a01_admit.hl7")

    assert MllpDecoder().feed(frame(message)) == [message]


def test_incomplete_frame_yields_nothing() -> None:
    decoder = MllpDecoder()

    assert decoder.feed(b"") == []
    assert decoder.feed(VT + ONE) == []


@pytest.mark.parametrize("split", range(1, len(ONE) + 3))
def test_frame_split_across_two_reads(split: int) -> None:
    """Covers every boundary, including between <FS> and <CR>."""
    wire = VT + ONE + FS + CR
    decoder = MllpDecoder()

    assert decoder.feed(wire[:split]) == []
    assert decoder.feed(wire[split:]) == [ONE]


def test_frame_arriving_one_byte_at_a_time() -> None:
    wire = VT + ONE + FS + CR
    decoder = MllpDecoder()

    received = [payload for byte in wire for payload in decoder.feed(bytes([byte]))]

    assert received == [ONE]


def test_several_frames_in_one_read() -> None:
    wire = VT + ONE + FS + CR + VT + TWO + FS + CR

    assert MllpDecoder().feed(wire) == [ONE, TWO]


def test_read_ending_inside_the_next_frame() -> None:
    decoder = MllpDecoder()

    assert decoder.feed(VT + ONE + FS + CR + VT + TWO[:5]) == [ONE]
    assert decoder.feed(TWO[5:] + FS + CR) == [TWO]


def test_decoders_do_not_share_state() -> None:
    first, second = MllpDecoder(), MllpDecoder()

    assert first.feed(VT + ONE) == []
    assert second.feed(VT + TWO + FS + CR) == [TWO]
    assert first.feed(FS + CR) == [ONE]


@pytest.mark.parametrize("encoding", ["utf-8", "latin-1"])
def test_payload_bytes_are_not_decoded(encoding: str) -> None:
    payload = "PID|1||||Muñoz^José\r".encode(encoding)

    assert MllpDecoder().feed(VT + payload + FS + CR) == [payload]
