"""Spec for the Kafka producer, from ADR 0001, ADR 0003 and ADR 0004.

These use the real client against the mock broker built into librdkafka, so they need no Docker.
"""

import asyncio
import threading
import time
from collections.abc import Awaitable, Callable, Iterator
from typing import Any

import pytest
from confluent_kafka import Consumer, Message, Producer

from hl7_fhir_bridge.config import Settings
from hl7_fhir_bridge.producer import MessageProducer, StoreError, producer_config

KEY = b"SYNTH_HOSP|MRN10001"
CORRELATION_ID = "0b0e7a52-6c1c-4a55-9d55-0c1f6a3f7f0e"
NO_BROKER = "127.0.0.1:1"  # nothing listens here


@pytest.fixture
def broker() -> Iterator[str]:
    """Start a mock broker and return its address."""
    cluster = Producer({"test.mock.num.brokers": 1})
    found = cluster.list_topics(timeout=5).brokers.values()
    yield ",".join(f"{b.host}:{b.port}" for b in found)


def make_settings(bootstrap_servers: str, **overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "kafka_bootstrap_servers": bootstrap_servers,
        "kafka_write_timeout_seconds": 5.0,
    }
    return Settings(**(values | overrides))


def run(settings: Settings, use: Callable[[MessageProducer], Awaitable[None]]) -> None:
    """Run ``use`` with an open producer, then close it."""

    async def main() -> None:
        producer = MessageProducer(settings)
        try:
            await use(producer)
        finally:
            await producer.close()

    asyncio.run(main())


def read_topic(broker: str, count: int) -> list[Message]:
    """Read ``count`` records from ``hl7.raw``, or as many as arrive within 10 s."""
    consumer = Consumer(
        {"bootstrap.servers": broker, "group.id": "spec", "auto.offset.reset": "earliest"}
    )
    consumer.subscribe(["hl7.raw"])
    records: list[Message] = []
    deadline = time.monotonic() + 10
    try:
        while len(records) < count and time.monotonic() < deadline:
            record = consumer.poll(0.5)
            if record is not None and record.error() is None:
                records.append(record)
    finally:
        consumer.close()
    return records


# What is written


def test_record_has_the_message_key_and_correlation_id(broker: str) -> None:
    message = "MSH|^~\\&|\rPID|1||||Muñoz\r".encode("latin-1")
    before = time.time()

    async def use(producer: MessageProducer) -> None:
        await producer.store(message, KEY, CORRELATION_ID)

    run(make_settings(broker), use)

    [record] = read_topic(broker, 1)
    assert record.value() == message  # exactly as received
    assert record.key() == KEY
    assert record.headers() == [("correlation-id", CORRELATION_ID.encode())]
    assert before - 1 <= record.timestamp()[1] / 1000 <= time.time() + 1  # the receive time


def test_message_at_the_size_limit_can_be_stored(broker: str) -> None:
    """The listener accepts it, so the producer must too. Check the client's default limit."""
    settings = make_settings(broker)
    message = b"x" * settings.mllp_max_message_bytes

    async def use(producer: MessageProducer) -> None:
        await producer.store(message, KEY, CORRELATION_ID)

    run(settings, use)

    [record] = read_topic(broker, 1)
    assert record.value() == message


def test_concurrent_writes_are_all_confirmed(broker: str) -> None:
    messages = {f"message {n}".encode() for n in range(50)}

    async def use(producer: MessageProducer) -> None:
        await asyncio.gather(*(producer.store(m, KEY, CORRELATION_ID) for m in messages))

    run(make_settings(broker), use)

    records = read_topic(broker, 50)
    assert {record.value() for record in records} == messages
    assert len({record.partition() for record in records}) == 1  # same key, same partition


# Configuration


def test_config_makes_a_confirmed_write_durable_and_ordered() -> None:
    config = producer_config(make_settings("kafka:9092", kafka_write_timeout_seconds=5.0))

    assert config["bootstrap.servers"] == "kafka:9092"
    assert config["acks"] == "all"
    assert config["enable.idempotence"] is True
    assert config["delivery.timeout.ms"] == 5000  # gives up when the listener does (ADR 0003)


# Failures


def test_kafka_down_raises_store_error() -> None:
    async def use(producer: MessageProducer) -> None:
        with pytest.raises(StoreError):
            await asyncio.wait_for(producer.store(b"message", KEY, CORRELATION_ID), timeout=5)

    run(make_settings(NO_BROKER, kafka_write_timeout_seconds=0.3), use)


def test_message_refused_by_the_client_raises_store_error(broker: str) -> None:
    """This one fails inside ``produce``, before there is any delivery to confirm."""

    async def use(producer: MessageProducer) -> None:
        with pytest.raises(StoreError):
            await producer.store(b"x" * 20 * 1024 * 1024, KEY, CORRELATION_ID)

    run(make_settings(broker), use)


def test_waiting_for_kafka_does_not_block_the_event_loop() -> None:
    async def use(producer: MessageProducer) -> None:
        write = asyncio.create_task(producer.store(b"message", KEY, CORRELATION_ID))
        longest = 0.0
        while not write.done():
            started = time.perf_counter()
            await asyncio.sleep(0.01)
            longest = max(longest, time.perf_counter() - started)

        assert isinstance(write.exception(), StoreError)
        assert longest < 0.2

    run(make_settings(NO_BROKER, kafka_write_timeout_seconds=0.5), use)


def test_confirmation_after_the_caller_gave_up_is_ignored() -> None:
    """The listener's timeout cancels ``store``, but the delivery callback still runs later."""
    loop_errors: list[dict[str, Any]] = []

    async def use(producer: MessageProducer) -> None:
        asyncio.get_running_loop().set_exception_handler(
            lambda _, context: loop_errors.append(context)
        )
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.05):
                await producer.store(b"message", KEY, CORRELATION_ID)
        await asyncio.sleep(2)  # the client gives up after 0.3 s, plus up to 1 s to notice

    run(make_settings(NO_BROKER, kafka_write_timeout_seconds=0.3), use)

    assert loop_errors == []


# Closing


def test_close_stops_the_poll_thread(broker: str) -> None:
    before = set(threading.enumerate())

    async def use(producer: MessageProducer) -> None:
        await producer.store(b"message", KEY, CORRELATION_ID)

    run(make_settings(broker), use)

    assert set(threading.enumerate()) <= before
