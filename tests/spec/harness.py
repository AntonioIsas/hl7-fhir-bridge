"""Listener spec harness: a fake Kafka, and the adapter that starts the listener."""

import threading
from collections.abc import Iterator
from contextlib import contextmanager

from hl7_fhir_bridge.config import Settings

Address = tuple[str, int]


class KafkaUnavailableError(Exception):
    """Raised by FakeKafka.write when Kafka is down."""


class FakeKafka:
    """Stands in for the Kafka producer.

    ``write`` returns once the write is confirmed and raises if it fails. While held, it blocks
    until released, then succeeds: a write that is confirmed late.
    """

    def __init__(self) -> None:
        self.messages: list[bytes] = []
        self.down = False
        self.write_started = threading.Event()
        self._held = False
        self._released = threading.Event()

    def write(self, message: bytes) -> None:
        self.write_started.set()
        if self.down:
            raise KafkaUnavailableError("broker not available")
        if self._held:
            self._released.wait(timeout=10)
        self.messages.append(message)

    def hold(self) -> None:
        self._held = True

    def release(self) -> None:
        self._released.set()


@contextmanager
def run_listener(settings: Settings, kafka: FakeKafka) -> Iterator[Address]:
    """Start the listener in the background, yield the address it listens on, stop it on exit.

    Write this adapter once the listener exists:
    - Bind to ``settings.mllp_host`` and ``settings.mllp_port``. The port is 0, so the OS picks
      a free one; yield the address actually bound.
    - Store messages with ``kafka.write``, wrapped to fit your producer's interface. It returns
      when the write is confirmed and raises when it fails.
    - Take the limits from ``settings``; the tests use small values to run quickly.
    """
    raise NotImplementedError("start the listener here")
    yield  # unreachable until implemented; makes this a generator
