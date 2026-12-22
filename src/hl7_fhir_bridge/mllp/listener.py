"""TCP listener: read frames, hand each message to Kafka, reply with an ACK.

Not started. When to ACK, and what to reply in each case, is decided in
``docs/adr/0001-when-to-ack.md``; the concurrency model, in ``docs/adr/0003-asyncio-listener.md``.
Expected behaviour: ``tests/spec/test_listener.py``.

Open questions:
- Connection limits.
"""
