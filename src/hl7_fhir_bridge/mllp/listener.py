"""TCP listener: read frames, hand each message to Kafka, reply with an ACK.

Not started. When to ACK, and what to reply in each case, is decided in
``docs/adr/0001-when-to-ack.md``. Expected behaviour: ``tests/spec/test_listener.py``.

Open questions:
- Concurrency model: asyncio or threads? How does it fit confluent-kafka's delivery callbacks?
- Connection limits, and graceful shutdown with a message in flight.
"""
