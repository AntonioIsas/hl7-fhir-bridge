"""Listener spec harness: a fake Kafka, and the adapter that starts the listener."""

import asyncio
import threading
from collections.abc import Iterator
from contextlib import contextmanager

from hl7_fhir_bridge.config import Settings
from hl7_fhir_bridge.mllp.listener import MllpListener
from hl7_fhir_bridge.producer import StoreError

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
    """Start the listener in the background, yield the address it listens on, stop it on exit."""

    # The defaults only keep the older tests running until the listener passes these.
    async def store(message: bytes, key: bytes = b"", correlation_id: str = "") -> None:
        try:
            await asyncio.to_thread(kafka.write, message)
        except KafkaUnavailableError as err:
            raise StoreError() from err
        return

    listener = MllpListener(settings, store)

    loop = asyncio.new_event_loop()
    thread = threading.Thread(target=loop.run_forever, daemon=True)
    thread.start()

    try:
        future = asyncio.run_coroutine_threadsafe(listener.start(), loop)
        host, port = future.result(timeout=3)
        yield host, port
    finally:
        asyncio.run_coroutine_threadsafe(listener.stop(), loop).result(timeout=8)
        loop.call_soon_threadsafe(loop.stop)
        thread.join(timeout=3)
