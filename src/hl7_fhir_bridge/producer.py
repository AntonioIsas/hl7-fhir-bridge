"""Publish raw HL7 messages to the ``hl7.raw`` topic.

Not started. Decided in ``docs/adr/0003-asyncio-listener.md`` (threads and callbacks) and
``docs/adr/0004-kafka-key-and-headers.md`` (key and headers).
Expected behaviour: ``tests/spec/test_producer.py``.
"""

from collections.abc import Awaitable, Callable

from hl7_fhir_bridge.config import Settings

type MessageStore = Callable[[bytes, bytes, str], Awaitable[None]]


class StoreError(Exception):
    """Error saving the message"""


def producer_config(settings: Settings) -> dict[str, str | int | float | bool]:
    """Return the ``confluent_kafka.Producer`` configuration."""
    raise NotImplementedError


class MessageProducer:
    """Create it, and use it, inside a running event loop."""

    def __init__(self, settings: Settings) -> None:
        raise NotImplementedError

    async def store(self, message: bytes, key: bytes, correlation_id: str) -> None:
        """Return once Kafka confirms the write.

        Raises ``StoreError`` for every way Kafka can fail to store the message.
        """
        raise NotImplementedError

    async def close(self) -> None:
        """Wait for pending writes, then stop the poll thread."""
        raise NotImplementedError
