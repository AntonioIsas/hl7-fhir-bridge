"""Consume ``hl7.raw`` and drive parse, match, map and store.

Not started.

Open questions:
- When are offsets committed, and which delivery guarantee does that give?
- What is the idempotency key, and where is it stored?
- Which failures are worth retrying, and which never succeed?
"""
