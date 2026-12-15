"""Check that the fixtures are the messages they claim to be."""

from collections.abc import Callable

import pytest


@pytest.mark.parametrize(
    ("name", "event", "mrn", "visit"),
    [
        ("adt_a01_admit.hl7", b"A01", b"MRN10001", b"V20001"),
        ("adt_a08_update.hl7", b"A08", b"MRN10001", b"V20001"),
        ("adt_a08_unknown_patient.hl7", b"A08", b"MRN10002", b"V20002"),
    ],
)
def test_fixture_fields(
    load_hl7: Callable[[str], bytes], name: str, event: bytes, mrn: bytes, visit: bytes
) -> None:
    message = load_hl7(name)
    segments = {line[:3]: line.split(b"|") for line in message.rstrip(b"\r").split(b"\r")}

    assert b"\n" not in message
    assert list(segments) == [b"MSH", b"EVN", b"PID", b"PV1"]
    assert segments[b"MSH"][8].split(b"^")[:2] == [b"ADT", event]
    assert segments[b"PID"][3].split(b"^")[0] == mrn
    assert segments[b"PV1"][19].split(b"^")[0] == visit
