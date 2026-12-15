"""TCP listener: read frames, hand each message to Kafka, reply with an ACK.

Not started.

Open questions:
- Concurrency model: asyncio or threads? How does it fit confluent-kafka's delivery callbacks?
- When is the ACK sent: on receipt, or after Kafka confirms the write?
- What does the sender see if Kafka is down or slow?
- Idle timeouts, connection limits, and graceful shutdown with a message in flight.
"""
