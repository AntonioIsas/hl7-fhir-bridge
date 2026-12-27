"""Spec for the MLLP listener, from the failure table in docs/adr/0001-when-to-ack.md.

The tests talk to the listener over a real socket and replace Kafka with FakeKafka.
The client framing below is written separately from the bridge's, on purpose.
"""

import socket
import threading
import time
from collections.abc import Callable

import pytest

from hl7_fhir_bridge.config import Settings
from tests.spec.harness import Address, FakeKafka, run_listener

VT = b"\x0b"
END = b"\x1c\r"
ADMIT_TYPE = b"ADT^A01^ADT_A01"

LoadHl7 = Callable[[str], bytes]


def connect(address: Address) -> socket.socket:
    return socket.create_connection(address, timeout=3)


def send(conn: socket.socket, message: bytes) -> None:
    conn.sendall(VT + message + END)


def read_ack(conn: socket.socket) -> bytes:
    """Read one framed reply and return its payload."""
    data = b""
    while not data.endswith(END):
        chunk = conn.recv(4096)
        assert chunk, f"connection closed before a full reply; got {data!r}"
        data += chunk
    assert data.startswith(VT)
    return data[1 : -len(END)]


def segment(ack: bytes, name: str) -> list[str]:
    """Return the fields of an ACK's segment, so that [1] is e.g. MSA-1."""
    text = ack.decode("ascii")
    return next(s for s in text.split("\r") if s.startswith(name)).split(text[3])


def msa(ack: bytes) -> list[str]:
    """Return the MSA fields of an ACK: [1] is the code, [2] the echoed control ID."""
    return segment(ack, "MSA")


def is_closed(conn: socket.socket, wait: float = 3.0) -> bool:
    """True if the listener closes the connection within ``wait`` seconds without sending."""
    conn.settimeout(wait)
    try:
        data = conn.recv(4096)
    except ConnectionResetError:
        return True
    except TimeoutError:
        return False
    assert data == b"", f"expected no reply, got {data!r}"
    return True


def assert_still_open(conn: socket.socket, message: bytes) -> None:
    send(conn, message)
    assert msa(read_ack(conn))[1] == "AA"


def with_type(message: bytes, message_type: bytes) -> bytes:
    """Replace MSH-9 of the admission fixture."""
    assert ADMIT_TYPE in message
    return message.replace(ADMIT_TYPE, message_type)


def padded(message: bytes, size: int) -> bytes:
    """Pad a message to exactly ``size`` bytes with an extra segment."""
    filler = b"ZZZ|"
    result = message + filler + b"x" * (size - len(message) - len(filler) - 1) + b"\r"
    assert len(result) == size
    return result


@pytest.fixture
def admit(load_hl7: LoadHl7) -> bytes:
    return load_hl7("adt_a01_admit.hl7")


# Accepted messages


def test_valid_message_is_stored_and_accepted(
    address: Address, kafka: FakeKafka, admit: bytes
) -> None:
    with connect(address) as conn:
        send(conn, admit)
        fields = msa(read_ack(conn))

    assert fields[1:3] == ["AA", "SYN00001"]
    assert kafka.messages == [admit]  # the payload exactly, without framing


def test_connection_serves_several_messages_in_order(
    address: Address, kafka: FakeKafka, admit: bytes, load_hl7: LoadHl7
) -> None:
    update = load_hl7("adt_a08_update.hl7")

    with connect(address) as conn:
        send(conn, admit)
        first = msa(read_ack(conn))
        send(conn, update)
        second = msa(read_ack(conn))

    assert first[1:3] == ["AA", "SYN00001"]
    assert second[1:3] == ["AA", "SYN00002"]
    assert kafka.messages == [admit, update]


@pytest.mark.parametrize("settings", [{"kafka_write_timeout_seconds": 5.0}], indirect=True)
def test_ack_is_sent_only_after_the_write_is_confirmed(
    address: Address, kafka: FakeKafka, admit: bytes
) -> None:
    kafka.hold()

    with connect(address) as conn:
        send(conn, admit)
        assert kafka.write_started.wait(timeout=3)
        conn.settimeout(0.3)
        with pytest.raises(TimeoutError):
            conn.recv(4096)  # nothing may arrive while the write is unconfirmed

        kafka.release()
        conn.settimeout(3)
        assert msa(read_ack(conn))[1] == "AA"


def test_a03_is_stored_and_accepted(address: Address, kafka: FakeKafka, admit: bytes) -> None:
    discharge = with_type(admit, b"ADT^A03^ADT_A03")

    with connect(address) as conn:
        send(conn, discharge)
        assert msa(read_ack(conn))[1] == "AA"

    assert kafka.messages == [discharge]


def test_message_is_stored_exactly_as_received(
    address: Address, kafka: FakeKafka, admit: bytes
) -> None:
    message = admit.replace(b"Testpatient", "Muñoz".encode("latin-1"))
    assert message != admit

    with connect(address) as conn:
        assert_still_open(conn, message)

    assert kafka.messages == [message]


@pytest.mark.parametrize("settings", [{"kafka_write_timeout_seconds": 5.0}], indirect=True)
def test_waiting_for_kafka_does_not_block_other_connections(
    address: Address, kafka: FakeKafka, admit: bytes
) -> None:
    kafka.hold()

    with connect(address) as waiting, connect(address) as other:
        send(waiting, admit)
        assert kafka.write_started.wait(timeout=3)

        send(other, with_type(admit, b"ADT^A02^ADT_A02"))  # answered without Kafka
        assert msa(read_ack(other))[1] == "AR"

        kafka.release()
        assert msa(read_ack(waiting))[1] == "AA"


def test_idle_connection_stays_open(address: Address, admit: bytes) -> None:
    """The frame timeout applies to an unfinished message, not to a quiet connection."""
    with connect(address) as conn:
        time.sleep(1.0)  # twice the frame timeout
        assert_still_open(conn, admit)


def test_message_at_the_size_limit_is_accepted(
    address: Address, kafka: FakeKafka, admit: bytes
) -> None:
    message = padded(admit, 1024)

    with connect(address) as conn:
        assert_still_open(conn, message)

    assert kafka.messages == [message]


def test_split_end_marker_does_not_count_towards_the_size_limit(
    address: Address, kafka: FakeKafka, admit: bytes
) -> None:
    """Until its <CR> arrives, the <FS> of the end marker looks like part of the message."""
    message = padded(admit, 1024)

    with connect(address) as conn:
        conn.sendall(VT + message + END[:1])
        time.sleep(0.1)  # let the listener read this part on its own
        conn.sendall(END[1:])
        assert msa(read_ack(conn))[1] == "AA"

    assert kafka.messages == [message]


# Rejected messages: AR, nothing stored, connection stays open


@pytest.mark.parametrize(
    "message_type", [b"ADT^A02^ADT_A02", b"ADT^A04^ADT_A01", b"ORU^R01^ORU_R01"]
)
def test_unsupported_event_is_rejected(
    address: Address, kafka: FakeKafka, admit: bytes, message_type: bytes
) -> None:
    with connect(address) as conn:
        send(conn, with_type(admit, message_type))
        assert msa(read_ack(conn))[1:3] == ["AR", "SYN00001"]
        assert_still_open(conn, admit)

    assert kafka.messages == [admit]


@pytest.mark.parametrize(
    ("field", "bad"),
    [(b"|T|2.5.1", b"|T|9.9"), (b"|T|2.5.1", b"|X|2.5.1")],
    ids=["version", "processing-id"],
)
def test_unacceptable_msh_is_rejected(
    address: Address, kafka: FakeKafka, admit: bytes, field: bytes, bad: bytes
) -> None:
    with connect(address) as conn:
        send(conn, admit.replace(field, bad))
        assert msa(read_ack(conn))[1:3] == ["AR", "SYN00001"]
        assert_still_open(conn, admit)

    assert kafka.messages == [admit]


def test_missing_control_id_is_rejected(address: Address, kafka: FakeKafka, admit: bytes) -> None:
    with connect(address) as conn:
        send(conn, admit.replace(b"SYN00001", b""))
        ack = read_ack(conn)
        assert msa(ack)[1:3] == ["AR", ""]
        assert segment(ack, "ERR")[3].split("^")[0] == "101"  # required field missing
        assert_still_open(conn, admit)

    assert kafka.messages == [admit]


def test_kafka_down_is_rejected_and_a_retry_succeeds(
    address: Address, kafka: FakeKafka, admit: bytes
) -> None:
    kafka.down = True

    with connect(address) as conn:
        send(conn, admit)
        assert msa(read_ack(conn))[1:3] == ["AR", "SYN00001"]

        kafka.down = False
        assert_still_open(conn, admit)

    assert kafka.messages == [admit]


def test_unconfirmed_write_is_rejected_after_the_timeout(
    address: Address, kafka: FakeKafka, admit: bytes
) -> None:
    kafka.hold()

    with connect(address) as conn:
        started = time.monotonic()
        send(conn, admit)
        fields = msa(read_ack(conn))
        elapsed = time.monotonic() - started

        assert fields[1:3] == ["AR", "SYN00001"]
        assert elapsed < 2  # timeout is 0.3 s

        kafka.release()
        assert_still_open(conn, admit)


# Broken input: the connection is closed


@pytest.mark.parametrize(
    "message", [b"this is not HL7\r", b"BHS|^~\\&|APP\r"], ids=["garbage", "batch-without-msh"]
)
def test_unreadable_msh_is_rejected_then_closed(
    address: Address, kafka: FakeKafka, message: bytes
) -> None:
    with connect(address) as conn:
        send(conn, message)
        assert msa(read_ack(conn))[1] == "AR"
        assert is_closed(conn)

    assert kafka.messages == []


# A long frame timeout, so only the size limit can close the connection in time.
@pytest.mark.parametrize("settings", [{"mllp_frame_timeout_seconds": 10.0}], indirect=True)
def test_message_over_the_size_limit_closes_the_connection(
    address: Address, kafka: FakeKafka
) -> None:
    with connect(address) as conn:
        conn.sendall(VT + b"MSH|" + b"x" * 2048)  # limit is 1024 bytes; no end marker
        assert is_closed(conn, wait=2)

    assert kafka.messages == []


def test_complete_message_over_the_size_limit_closes_the_connection(
    address: Address, kafka: FakeKafka, admit: bytes
) -> None:
    """One byte over, with its end marker: it must not be stored or answered."""
    with connect(address) as conn:
        send(conn, padded(admit, 1025))
        assert is_closed(conn, wait=2)

    assert kafka.messages == []


def test_start_marker_inside_a_message_closes_the_connection(
    address: Address, kafka: FakeKafka, admit: bytes
) -> None:
    with connect(address) as conn:
        conn.sendall(VT + admit[:50] + VT + admit + END)
        assert is_closed(conn)

    assert kafka.messages == []


def test_unfinished_message_closes_the_connection(
    address: Address, kafka: FakeKafka, admit: bytes
) -> None:
    with connect(address) as conn:
        started = time.monotonic()
        conn.sendall(VT + admit)  # no end marker
        assert is_closed(conn)
        assert time.monotonic() - started < 2  # timeout is 0.5 s

    assert kafka.messages == []


def test_frame_timeout_counts_from_the_start_of_the_message(address: Address, admit: bytes) -> None:
    """A sender trickling bytes can't keep a message open forever."""
    with connect(address) as conn:
        started = time.monotonic()
        conn.sendall(VT)
        try:
            for byte in admit[:30]:
                conn.sendall(bytes([byte]))
                time.sleep(0.1)
        except OSError:
            pass  # closed while we were still sending
        assert is_closed(conn)
        assert time.monotonic() - started < 2  # timeout is 0.5 s


@pytest.mark.parametrize("settings", [{"mllp_frame_timeout_seconds": 1.0}], indirect=True)
def test_each_message_gets_its_own_frame_timeout(
    address: Address, kafka: FakeKafka, admit: bytes, load_hl7: LoadHl7
) -> None:
    """One read ends a message and starts the next, which must not inherit its deadline."""
    update = load_hl7("adt_a08_update.hl7")

    with connect(address) as conn:
        conn.sendall(VT + admit[:50])
        time.sleep(0.6)
        conn.sendall(admit[50:] + END + VT + update[:50])
        time.sleep(0.6)  # 1.2 s after the first message started, 0.6 s after the second
        conn.sendall(update[50:] + END)

        replies = read_ack(conn)
        if b"SYN00002" not in replies:  # both replies can arrive in one read
            replies += read_ack(conn)

    assert b"MSA|AA|SYN00001" in replies
    assert b"MSA|AA|SYN00002" in replies
    assert kafka.messages == [admit, update]


def test_message_started_in_the_same_read_can_time_out(
    address: Address, kafka: FakeKafka, admit: bytes
) -> None:
    with connect(address) as conn:
        conn.sendall(VT + admit + END + VT + admit[:50])  # the second never ends
        assert msa(read_ack(conn))[1] == "AA"
        assert is_closed(conn, wait=2)  # timeout is 0.5 s

    assert kafka.messages == [admit]


def test_frame_timeout_stops_when_the_message_is_complete(address: Address, admit: bytes) -> None:
    with connect(address) as conn:
        conn.sendall(VT + admit[:50])
        time.sleep(0.1)  # let the listener read this part on its own
        conn.sendall(admit[50:] + END)
        assert msa(read_ack(conn))[1] == "AA"

        time.sleep(1.0)  # idle for twice the frame timeout
        assert_still_open(conn, admit)


# Shutdown: leaving ``run_listener`` stops the listener


@pytest.mark.parametrize("settings", [{"kafka_write_timeout_seconds": 5.0}], indirect=True)
def test_shutdown_finishes_the_message_in_flight(
    settings: Settings, kafka: FakeKafka, admit: bytes
) -> None:
    kafka.hold()
    running = run_listener(settings, kafka)
    address = running.__enter__()
    stopping = threading.Thread(target=running.__exit__, args=(None, None, None), daemon=True)

    with connect(address) as conn:
        send(conn, admit)
        assert kafka.write_started.wait(timeout=3)

        stopping.start()
        time.sleep(0.3)  # let the shutdown begin while the write is unconfirmed
        kafka.release()

        assert msa(read_ack(conn))[1:3] == ["AA", "SYN00001"]
        assert is_closed(conn)

    stopping.join(timeout=3)
    assert not stopping.is_alive()
    assert kafka.messages == [admit]


@pytest.mark.parametrize("settings", [{"kafka_write_timeout_seconds": 5.0}], indirect=True)
def test_shutdown_finishes_only_the_current_message(
    settings: Settings, kafka: FakeKafka, admit: bytes
) -> None:
    """Messages waiting behind it in the same read were never acknowledged, so they are dropped."""
    msh = admit.split(b"\r")[0]
    first = msh + b"\rPID|1||MRN10001^^^SYNTH_HOSP^MR\r"  # short, so both fit in one read
    second = first.replace(b"SYN00001", b"SYN00002")
    kafka.hold()
    running = run_listener(settings, kafka)
    address = running.__enter__()
    stopping = threading.Thread(target=running.__exit__, args=(None, None, None), daemon=True)

    with connect(address) as conn:
        conn.sendall(VT + first + END + VT + second + END)
        assert kafka.write_started.wait(timeout=3)

        stopping.start()
        time.sleep(0.3)  # let the shutdown begin while the first write is unconfirmed
        kafka.release()

        assert msa(read_ack(conn))[1:3] == ["AA", "SYN00001"]
        assert is_closed(conn)

    stopping.join(timeout=3)
    assert not stopping.is_alive()
    assert kafka.messages == [first]


def test_shutdown_does_not_wait_for_idle_connections(
    settings: Settings, kafka: FakeKafka, admit: bytes
) -> None:
    running = run_listener(settings, kafka)
    address = running.__enter__()
    stopping = threading.Thread(target=running.__exit__, args=(None, None, None), daemon=True)

    with connect(address) as conn:
        assert_still_open(conn, admit)  # the listener has accepted the connection
        stopping.start()
        assert is_closed(conn)
        stopping.join(timeout=3)
        assert not stopping.is_alive()
