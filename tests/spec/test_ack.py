"""Spec for the original-mode ACK. It describes the content, not when the ACK is sent."""

import time
from collections.abc import Callable

import pytest
from hl7.ack import AckCode, AckError, ErrorCode

from hl7_fhir_bridge import ack as ack_module
from hl7_fhir_bridge.ack import build_ack


@pytest.fixture
def admit(load_hl7: Callable[[str], bytes]) -> bytes:
    return load_hl7("adt_a01_admit.hl7")


def field(message: bytes, segment: str, number: int) -> str:
    """Return an HL7 field, e.g. ``field(ack, "MSA", 1)`` for MSA-1."""
    text = message.decode("ascii")
    separator = text[3]  # MSH-1
    fields = next(s for s in text.split("\r") if s.startswith(segment)).split(separator)
    # MSH-1 is the separator itself, so MSH fields sit one position earlier.
    index = number - 1 if segment == "MSH" else number
    return fields[index] if index < len(fields) else ""


@pytest.mark.parametrize("code", list(AckCode))
def test_msa_1_is_the_given_code(admit: bytes, code: AckCode) -> None:
    assert field(build_ack(admit, code), "MSA", 1) == code.value


def test_msa_2_echoes_the_inbound_control_id(admit: bytes) -> None:
    assert field(build_ack(admit, AckCode.AA), "MSA", 2) == "SYN00001"


def test_control_id_is_found_when_the_sender_uses_other_delimiters(admit: bytes) -> None:
    # Delimiters are declared in MSH-1 and MSH-2, not fixed.
    message = admit.replace(b"|", b"!")

    assert field(build_ack(message, AckCode.AA), "MSA", 2) == "SYN00001"


def test_sender_and_receiver_are_swapped(admit: bytes) -> None:
    ack = build_ack(admit, AckCode.AA)

    assert field(ack, "MSH", 3) == "FHIR_BRIDGE"
    assert field(ack, "MSH", 4) == "BRIDGE_FAC"
    assert field(ack, "MSH", 5) == "SYNTH_ADT"
    assert field(ack, "MSH", 6) == "SYNTH_HOSP"


def test_message_type_is_ack(admit: bytes) -> None:
    assert field(build_ack(admit, AckCode.AA), "MSH", 9).split("^")[0] == "ACK"


def test_has_a_timestamp(admit: bytes) -> None:
    assert field(build_ack(admit, AckCode.AA), "MSH", 7)[:8].isdigit()


def test_has_its_own_control_id(admit: bytes) -> None:
    first = field(build_ack(admit, AckCode.AA), "MSH", 10)
    second = field(build_ack(admit, AckCode.AA), "MSH", 10)

    assert first and second
    assert len({first, second, "SYN00001"}) == 3


def test_keeps_processing_id_and_version(admit: bytes) -> None:
    ack = build_ack(admit, AckCode.AA)

    assert field(ack, "MSH", 11) == "T"
    assert field(ack, "MSH", 12) == "2.5.1"


def test_segments_end_with_cr_and_are_not_framed(admit: bytes) -> None:
    ack = build_ack(admit, AckCode.AA)

    assert ack.startswith(b"MSH")
    assert ack.endswith(b"\r")
    assert b"\n" not in ack


def test_does_not_return_patient_data(admit: bytes) -> None:
    ack = build_ack(admit, AckCode.AA)

    assert b"MRN10001" not in ack
    assert b"Testpatient" not in ack


# Character sets: the ACK must not depend on the encoding of the inbound message.


def test_non_utf8_patient_data_does_not_prevent_the_ack(admit: bytes) -> None:
    message = admit.replace(b"Testpatient", "Muñoz".encode("latin-1"))
    assert message != admit

    ack = build_ack(message, AckCode.AA)

    assert field(ack, "MSA", 1) == "AA"
    assert field(ack, "MSA", 2) == "SYN00001"


@pytest.mark.parametrize("encoding", ["utf-8", "latin-1"])
def test_non_ascii_facility_is_echoed_byte_for_byte(admit: bytes, encoding: str) -> None:
    facility = "HÔSP".encode(encoding)
    message = admit.replace(b"SYNTH_HOSP", facility)
    assert message != admit

    ack = build_ack(message, AckCode.AA)

    # MSH-6. Compared as bytes, because field() only reads ASCII.
    assert ack.split(b"\r")[0].split(b"|")[5] == facility


# Error detail: goes in ERR, never in MSA-3, and never carries patient data.


def test_error_detail_goes_in_err(admit: bytes) -> None:
    error = AckError(code=ErrorCode.UNSUPPORTED_EVENT_CODE, text="Event not supported")

    ack = build_ack(admit, AckCode.AR, error=error)

    assert field(ack, "MSA", 1) == "AR"
    assert field(ack, "MSA", 3) == ""
    assert field(ack, "ERR", 3).split("^")[0] == "201"  # HL7 table 0357
    assert field(ack, "ERR", 4) == "E"
    assert field(ack, "ERR", 8) == "Event not supported"


def test_no_err_segment_without_an_error(admit: bytes) -> None:
    assert b"\rERR" not in build_ack(admit, AckCode.AA)


def test_error_points_at_a_field_without_returning_its_value(admit: bytes) -> None:
    error = AckError(code=ErrorCode.DATA_TYPE_ERROR, location="PID.3")

    ack = build_ack(admit, AckCode.AR, error=error)

    assert field(ack, "ERR", 2).startswith("PID")
    assert b"MRN10001" not in ack
    assert b"Testpatient" not in ack


# Unreadable MSH: a generic AR. It takes no input, so it can't echo anything (ADR 0001, 0002).


def test_unreadable_msh_gets_an_ar_without_a_control_id_to_echo() -> None:
    ack = ack_module.build_unreadable_ack()

    assert field(ack, "MSA", 1) == "AR"
    assert field(ack, "MSA", 2) == ""


def test_unreadable_msh_ack_has_a_valid_header_of_its_own() -> None:
    ack = ack_module.build_unreadable_ack()

    assert ack.startswith(b"MSH|^~\\&|")
    assert field(ack, "MSH", 7)[:8].isdigit()
    assert field(ack, "MSH", 9).split("^")[0] == "ACK"
    assert field(ack, "MSH", 11) in {"P", "T", "D"}  # HL7 table 0103
    assert field(ack, "MSH", 12).startswith("2.")
    assert ack.endswith(b"\r")
    assert b"\n" not in ack


def test_unreadable_msh_acks_have_different_control_ids() -> None:
    first = field(ack_module.build_unreadable_ack(), "MSH", 10)
    second = field(ack_module.build_unreadable_ack(), "MSH", 10)

    assert first and second
    assert first != second


def test_large_message_is_acknowledged_quickly(admit: bytes) -> None:
    """Only the MSH matters: parsing the whole message would stall every connection."""
    message = admit + b"OBX|1|NM|789-8^RBC^LN||4.9|10*6/uL|3.9-5.5|N|||F\r" * 19_000

    started = time.perf_counter()
    ack = build_ack(message, AckCode.AA)
    elapsed = time.perf_counter() - started

    assert field(ack, "MSA", 2) == "SYN00001"
    assert elapsed < 0.1
