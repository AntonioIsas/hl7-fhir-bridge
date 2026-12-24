"""Publish raw HL7 messages to the ``hl7.raw`` topic.

Not started.

Open questions:
- Message key: what keeps one patient's events in order, and is it known before parsing?
- Which producer settings make "written" mean durable (acks, idempotence, timeouts)?
- What travels in the headers (correlation ID, receive time) and what in the value?
"""


class StoreError(Exception):
    """Error saving the message"""


async def produce_message(message: bytes) -> None:
    raise NotImplementedError
