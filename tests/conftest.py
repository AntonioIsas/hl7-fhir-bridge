from collections.abc import Callable
from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture
def load_hl7() -> Callable[[str], bytes]:
    """Load a ``.hl7`` fixture as wire bytes, with ``\\r`` segment terminators."""

    def load(name: str) -> bytes:
        return (FIXTURES / name).read_bytes().replace(b"\n", b"\r")

    return load
