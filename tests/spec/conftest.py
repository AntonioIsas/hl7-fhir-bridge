from collections.abc import Iterator
from typing import Any

import pytest

from hl7_fhir_bridge.config import Settings
from tests.spec.harness import Address, FakeKafka, run_listener


@pytest.fixture
def settings(request: pytest.FixtureRequest) -> Settings:
    """Small limits so the tests run quickly. Override with ``indirect`` parametrization."""
    overrides: dict[str, Any] = getattr(request, "param", {})
    values: dict[str, Any] = {
        "mllp_host": "127.0.0.1",
        "mllp_port": 0,
        "mllp_max_message_bytes": 1024,
        "mllp_frame_timeout_seconds": 0.5,
        "kafka_write_timeout_seconds": 0.3,
    }
    return Settings(**(values | overrides))


@pytest.fixture
def kafka() -> Iterator[FakeKafka]:
    fake = FakeKafka()
    yield fake
    fake.release()  # don't leave a held write blocking a thread


@pytest.fixture
def address(settings: Settings, kafka: FakeKafka) -> Iterator[Address]:
    with run_listener(settings, kafka) as bound:
        yield bound
