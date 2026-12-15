"""Spec for the original-mode ACK. It describes the content, not when the ACK is sent."""

from collections.abc import Callable

import pytest

from hl7_fhir_bridge.ack import AckCode, build_ack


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
