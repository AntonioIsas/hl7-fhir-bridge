"""Spec for reading the MSH fields the listener decides on."""

import time
from collections.abc import Callable

import pytest

from hl7_fhir_bridge.header import Header, UnreadableHeaderError, read_header


@pytest.fixture
def admit(load_hl7: Callable[[str], bytes]) -> bytes:
    return load_hl7("adt_a01_admit.hl7")


ADMIT_HEADER = Header(
    message_type="ADT",
    trigger_event="A01",
    control_id="SYN00001",
    processing_id="T",
    version="2.5.1",
)


def test_reads_the_fields(admit: bytes) -> None:
    assert read_header(admit) == ADMIT_HEADER


def test_uses_the_delimiters_the_message_declares(admit: bytes) -> None:
    message = admit.replace(b"|", b"!").replace(b"^", b"$")

    assert read_header(message) == ADMIT_HEADER


def test_non_utf8_patient_data_does_not_matter(admit: bytes) -> None:
    message = admit.replace(b"Testpatient", "Muñoz".encode("latin-1"))
    assert message != admit

    assert read_header(message) == ADMIT_HEADER


def test_empty_control_id_is_readable(admit: bytes) -> None:
    assert read_header(admit.replace(b"SYN00001", b"")).control_id == ""


def test_missing_trigger_event_is_empty(admit: bytes) -> None:
    header = read_header(admit.replace(b"ADT^A01^ADT_A01", b"ADT"))

    assert (header.message_type, header.trigger_event) == ("ADT", "")


def test_fields_missing_from_a_short_msh_are_empty() -> None:
    assert read_header(b"MSH|^~\\&|APP|FAC\r") == Header("", "", "", "", "")


@pytest.mark.parametrize(
    "message",
    [b"", b"this is not HL7\r", b"\xff\xfe", b"PID|1\r", b"MSH", b"BHS|^~\\&|APP\r"],
    ids=["empty", "garbage", "non-utf8-garbage", "no-msh", "no-separator", "batch-without-msh"],
)
def test_every_unreadable_header_raises_the_same_error(message: bytes) -> None:
    with pytest.raises(UnreadableHeaderError):
        read_header(message)


def test_batches_are_not_supported(admit: bytes) -> None:
    """The message must start with its MSH, even if one follows the batch header."""
    with pytest.raises(UnreadableHeaderError):
        read_header(b"BHS|^~\\&|APP\r" + admit)


def test_large_message_is_read_quickly(admit: bytes) -> None:
    """Only the MSH matters: parsing the whole message would stall every connection."""
    message = admit + b"OBX|1|NM|789-8^RBC^LN||4.9|10*6/uL|3.9-5.5|N|||F\r" * 19_000

    started = time.perf_counter()
    header = read_header(message)
    elapsed = time.perf_counter() - started

    assert header == ADMIT_HEADER
    assert elapsed < 0.1
