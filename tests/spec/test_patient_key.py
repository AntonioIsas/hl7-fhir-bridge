"""Spec for the Kafka key, from docs/adr/0004-kafka-key-and-headers.md."""

import time
from collections.abc import Callable

import pytest

from hl7_fhir_bridge.patient_key import MissingPatientKeyError, read_patient_key

PATIENT_ID = b"MRN10001^^^SYNTH_HOSP^MR"
KEY = b"SYNTH_HOSP|MRN10001"


@pytest.fixture
def admit(load_hl7: Callable[[str], bytes]) -> bytes:
    return load_hl7("adt_a01_admit.hl7")


def with_pid3(message: bytes, pid3: bytes) -> bytes:
    assert PATIENT_ID in message
    return message.replace(PATIENT_ID, pid3)


def test_key_is_the_issuer_and_the_id(admit: bytes) -> None:
    assert read_patient_key(admit) == KEY


def test_admission_and_update_share_a_key(admit: bytes, load_hl7: Callable[[str], bytes]) -> None:
    assert read_patient_key(load_hl7("adt_a08_update.hl7")) == read_patient_key(admit)


def test_same_id_from_another_issuer_is_another_key(admit: bytes) -> None:
    other = with_pid3(admit, b"MRN10001^^^OTHER_HOSP^MR")

    assert read_patient_key(other) == b"OTHER_HOSP|MRN10001"


# Choosing the repetition


@pytest.mark.parametrize(
    ("pid3", "key"),
    [
        (PATIENT_ID + b"~900^^^SYNTH_GOV^SS", KEY),
        (b"900^^^SYNTH_GOV^SS~" + PATIENT_ID, KEY),
        (b"900^^^SYNTH_GOV^SS~800^^^SYNTH_DMV^DL", b"SYNTH_GOV|900"),
        (b"^^^SYNTH_GOV^SS~800^^^SYNTH_DMV^DL", b"SYNTH_DMV|800"),
        (b"^^^SYNTH_HOSP^MR~900^^^SYNTH_GOV^SS", b"SYNTH_GOV|900"),
        (b"^^^SYNTH_HOSP^MR~" + PATIENT_ID, KEY),
        (b"900~" + PATIENT_ID, KEY),
        (b"900^^^SYNTH_GOV", b"SYNTH_GOV|900"),
        (b"900~800", b"SYNTH_HOSP|900"),
        (b'""^^^SYNTH_HOSP^MR~900^^^SYNTH_GOV^SS', b"SYNTH_GOV|900"),
    ],
    ids=[
        "mr-first",
        "mr-last",
        "no-mr-takes-the-first",
        "no-mr-skips-an-empty-id",
        "mr-with-an-empty-id-does-not-count",
        "second-mr-if-the-first-is-empty",
        "repetition-without-a-type",
        "only-id-has-no-type",
        "plain-ids-take-the-first",
        "mr-with-a-null-id-does-not-count",
    ],
)
def test_chooses_the_repetition(admit: bytes, pid3: bytes, key: bytes) -> None:
    assert read_patient_key(with_pid3(admit, pid3)) == key


# Who issued the ID


@pytest.mark.parametrize(
    "pid3",
    [b"MRN10001^^^^MR", b"MRN10001", b'MRN10001^^^""^MR'],
    ids=["empty", "absent", "hl7-null"],
)
def test_sending_facility_replaces_a_missing_issuer(admit: bytes, pid3: bytes) -> None:
    message = with_pid3(admit, pid3).replace(b"|SYNTH_HOSP|", b"|SENDING_FAC|", 1)

    assert read_patient_key(message) == b"SENDING_FAC|MRN10001"


@pytest.mark.parametrize("pid3", [b"MRN10001^^^^MR", b"MRN10001"], ids=["typed", "plain"])
def test_id_alone_is_the_key_without_issuer_or_sending_facility(admit: bytes, pid3: bytes) -> None:
    """Both fields are optional in HL7 2.5, so the message is still valid."""
    message = with_pid3(admit, pid3).replace(b"|SYNTH_HOSP|", b"||", 1)

    assert read_patient_key(message) == b"MRN10001"


@pytest.mark.parametrize("facility", [b" ", b'""'], ids=["blank", "hl7-null"])
def test_empty_sending_facility_is_not_an_issuer(admit: bytes, facility: bytes) -> None:
    message = with_pid3(admit, b"MRN10001").replace(b"|SYNTH_HOSP|", b"|" + facility + b"|", 1)

    assert read_patient_key(message) == b"MRN10001"


# No usable ID


@pytest.mark.parametrize(
    "pid3",
    [b"", b"^^^SYNTH_HOSP^MR", b"^^^SYNTH_HOSP^MR~^^^SYNTH_GOV^SS", b"  ^^^SYNTH_HOSP^MR", b'""'],
    ids=["empty", "no-id", "no-id-in-any-repetition", "blank-id", "hl7-null"],
)
def test_no_usable_id_is_an_error(admit: bytes, pid3: bytes) -> None:
    with pytest.raises(MissingPatientKeyError):
        read_patient_key(with_pid3(admit, pid3))


@pytest.mark.parametrize("rest", [b"", b"EVN||20260105083000\r", b"PID|1\r"])
def test_missing_or_short_pid_segment_is_an_error(admit: bytes, rest: bytes) -> None:
    msh = admit.split(b"\r")[0] + b"\r"

    with pytest.raises(MissingPatientKeyError):
        read_patient_key(msh + rest)


def test_error_does_not_contain_patient_data(admit: bytes) -> None:
    message = with_pid3(admit, b"^^^SYNTH_HOSP^MR")

    with pytest.raises(MissingPatientKeyError) as caught:
        read_patient_key(message)

    assert "Testpatient" not in str(caught.value)


# Finding the segment


def test_uses_the_delimiters_the_message_declares(admit: bytes) -> None:
    """The key keeps its own format, so the same patient has the same key."""
    message = with_pid3(admit, b"900^^^SYNTH_GOV^SS~" + PATIENT_ID)
    message = message.replace(b"|", b"!").replace(b"^", b"$").replace(b"~", b"*")

    assert read_patient_key(message) == KEY


def test_pid_inside_another_segment_is_ignored(admit: bytes) -> None:
    message = admit.replace(b"\rPID|", b"\rZZZ|PID|1||WRONG^^^SYNTH_HOSP^MR\rPID|")
    assert message != admit

    assert read_patient_key(message) == KEY


def test_segment_whose_name_starts_with_pid_is_ignored(admit: bytes) -> None:
    message = admit.replace(b"\rPID|", b"\rPIDX|1||WRONG^^^SYNTH_HOSP^MR\rPID|")
    assert message != admit

    assert read_patient_key(message) == KEY


def test_non_utf8_patient_data_does_not_matter(admit: bytes) -> None:
    """Unlike the MSH, the PID segment has the patient's name in it."""
    message = admit.replace(b"Testpatient", "Muñoz".encode("latin-1"))
    assert message != admit

    assert read_patient_key(message) == KEY


def test_large_message_is_read_quickly(admit: bytes) -> None:
    """Parsing the whole message would stall every connection."""
    message = admit + b"OBX|1|NM|789-8^RBC^LN||4.9|10*6/uL|3.9-5.5|N|||F\r" * 19_000

    started = time.perf_counter()
    key = read_patient_key(message)
    elapsed = time.perf_counter() - started

    assert key == KEY
    assert elapsed < 0.1
