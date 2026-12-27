"""Read the Kafka key of a message: the patient's ID and who issued it.

Not started. Decided in ``docs/adr/0004-kafka-key-and-headers.md``.
Expected behaviour: ``tests/spec/test_patient_key.py``.
"""


class MissingPatientKeyError(ValueError):
    """The message has no usable patient ID, or nothing says who issued it. Reply AR (ADR 0004)."""


def read_patient_key(message: bytes) -> bytes:
    """Return the key, e.g. ``b"SYNTH_HOSP|MRN10001"``. The message must have a readable MSH.

    Raises ``MissingPatientKeyError`` if there is no key.
    """
    raise NotImplementedError
