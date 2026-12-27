"""Spec for the decision on one message, from the table in docs/adr/0001-when-to-ack.md.

The key and correlation ID passed to the store come from docs/adr/0004-kafka-key-and-headers.md.

No sockets: ``test_listener.py`` covers the connection.
"""

import asyncio
import uuid
from collections.abc import Callable

import pytest

from hl7_fhir_bridge.mllp.listener import process_message
from hl7_fhir_bridge.producer import StoreError

ADMIT_TYPE = b"ADT^A01^ADT_A01"


class FakeStore:
    """Records messages. ``error`` makes the write fail, ``delay`` makes it slow."""

    def __init__(self, error: Exception | None = None, delay: float = 0) -> None:
        self.messages: list[bytes] = []
        self.keys: list[bytes] = []
        self.correlation_ids: list[str] = []
        self.error = error
        self.delay = delay

    # The defaults only keep the older tests running until process_message passes these.
    async def __call__(self, message: bytes, key: bytes = b"", correlation_id: str = "") -> None:
        await asyncio.sleep(self.delay)
        if self.error:
            raise self.error
        self.messages.append(message)
        self.keys.append(key)
        self.correlation_ids.append(correlation_id)


def process(message: bytes, store: FakeStore, timeout: float = 1.0) -> tuple[bytes, bool]:
    return asyncio.run(process_message(message, store, timeout))


def segment(ack: bytes, name: str) -> list[str]:
    """Return the fields of an ACK's segment, so that [1] is e.g. MSA-1."""
    lines = ack.decode("ascii").split("\r")
    return next(line for line in lines if line.startswith(name)).split("|")


@pytest.fixture
def admit(load_hl7: Callable[[str], bytes]) -> bytes:
    return load_hl7("adt_a01_admit.hl7")


@pytest.mark.parametrize("message_type", [ADMIT_TYPE, b"ADT^A03^ADT_A03", b"ADT^A08^ADT_A01"])
@pytest.mark.parametrize("version", [b"2.5", b"2.5.1"])
@pytest.mark.parametrize("processing_id", [b"P", b"T"])
def test_accepted_message_is_stored_unchanged(
    admit: bytes, message_type: bytes, version: bytes, processing_id: bytes
) -> None:
    message = admit.replace(ADMIT_TYPE, message_type)
    message = message.replace(b"|T|2.5.1", b"|" + processing_id + b"|" + version)
    store = FakeStore()

    ack, close = process(message, store)

    assert segment(ack, "MSA")[1:3] == ["AA", "SYN00001"]
    assert b"\rERR" not in ack
    assert not close
    assert store.messages == [message]


@pytest.mark.parametrize(
    ("old", "new", "code", "location"),
    [
        (b"SYN00001", b"", "101", "MSH^1^10"),
        (b"|T|2.5.1", b"|D|2.5.1", "202", "MSH^1^11"),
        (b"|T|2.5.1", b"|T|2.7", "203", "MSH^1^12"),
        (ADMIT_TYPE, b"ORU^R01^ORU_R01", "200", "MSH^1^9^1^1"),
        (ADMIT_TYPE, b"ORU^A01", "200", "MSH^1^9^1^1"),
        (ADMIT_TYPE, b"ADT^A02^ADT_A02", "201", "MSH^1^9^1^2"),
        (ADMIT_TYPE, b"ADT", "201", "MSH^1^9^1^2"),
    ],
    ids=[
        "no-control-id",
        "processing-id",
        "version",
        "message-type",
        "supported-event-of-another-type",
        "event",
        "no-event",
    ],
)
def test_rejected_message_says_why_and_is_not_stored(
    admit: bytes, old: bytes, new: bytes, code: str, location: str
) -> None:
    message = admit.replace(old, new)
    assert message != admit
    store = FakeStore()

    ack, close = process(message, store)

    assert segment(ack, "MSA")[1] == "AR"
    assert segment(ack, "ERR")[2] == location
    assert segment(ack, "ERR")[3].split("^")[0] == code
    assert not close
    assert store.messages == []


def test_unreadable_header_is_rejected_and_closes() -> None:
    store = FakeStore()

    ack, close = process(b"this is not HL7\r", store)

    assert segment(ack, "MSA")[1] == "AR"
    assert close
    assert store.messages == []


@pytest.mark.parametrize(
    "store",
    [FakeStore(error=StoreError("broker not available")), FakeStore(delay=5)],
    ids=["write-fails", "write-too-slow"],
)
def test_unconfirmed_write_is_rejected_as_an_internal_error(admit: bytes, store: FakeStore) -> None:
    ack, close = process(admit, store, timeout=0.05)

    assert segment(ack, "MSA")[1:3] == ["AR", "SYN00001"]
    assert segment(ack, "ERR")[3].split("^")[0] == "207"
    assert b"broker" not in ack  # exception text stays in our logs
    assert not close
    assert store.messages == []


def test_unexpected_error_is_not_reported_as_kafka_down(admit: bytes) -> None:
    with pytest.raises(RuntimeError):
        process(admit, FakeStore(error=RuntimeError("a bug")))


# Key and correlation ID (ADR 0004)

PATIENT_ID = b"MRN10001^^^SYNTH_HOSP^MR"


def test_message_is_stored_with_its_patient_key(admit: bytes) -> None:
    store = FakeStore()

    process(admit, store)

    assert store.keys == [b"SYNTH_HOSP|MRN10001"]


def test_each_receipt_gets_its_own_correlation_id(admit: bytes) -> None:
    """A resend repeats MSH-10, so only the correlation ID tells the two receipts apart."""
    store = FakeStore()

    process(admit, store)
    process(admit, store)

    first, second = (uuid.UUID(value) for value in store.correlation_ids)
    assert first != second


@pytest.mark.parametrize(
    ("old", "new"),
    [
        (PATIENT_ID, b""),
        (b"\rPID|", b"\rZZZ|"),
        (b"SYNTH_HOSP", b""),  # neither PID-3.4 nor MSH-4 says who issued the ID
    ],
    ids=["empty-pid-3", "no-pid-segment", "no-issuer"],
)
def test_message_without_a_patient_key_is_rejected(admit: bytes, old: bytes, new: bytes) -> None:
    message = admit.replace(old, new)
    assert message != admit
    store = FakeStore()

    ack, close = process(message, store)

    assert segment(ack, "MSA")[1:3] == ["AR", "SYN00001"]
    assert segment(ack, "ERR")[2] == "PID^1^3"
    assert segment(ack, "ERR")[3].split("^")[0] == "101"
    assert not close
    assert store.messages == []


def test_header_is_checked_before_the_patient_id(admit: bytes) -> None:
    """An unsupported message isn't blamed on its PID, which it may not even have."""
    message = admit.replace(ADMIT_TYPE, b"ORU^R01^ORU_R01").replace(PATIENT_ID, b"")

    ack, _ = process(message, FakeStore())

    assert segment(ack, "ERR")[3].split("^")[0] == "200"
