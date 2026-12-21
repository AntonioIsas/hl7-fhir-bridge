# 0003: Use asyncio for the listener

- Status: accepted
- Date: 2026-12-20

## Context

The listener holds many TCP connections, most of them idle. Each connection waits up to 5 s for Kafka to confirm a write before replying (ADR 0001).

Each connection needs its own timeouts: 30 s to finish a started message, and 5 s for the Kafka write.

## Options

- **A. A thread per connection.** Simple, blocking code, but each connection costs a thread, and timeouts rely on socket timeouts.
- **B. asyncio.** One event loop serves all connections. Waiting for a message or for Kafka doesn't block a thread, and `asyncio.timeout` wraps any wait.

## Decision

We will use asyncio for the listener (option B).

Each connection runs as its own coroutine. It reads from the stream, passes the bytes to `MllpDecoder`, writes each message to Kafka, and waits for the confirmation before replying.

**Why not A.** Threads would work at this scale. Asyncio makes idle connections cheap and gives us one way to apply both timeouts.

**Kafka producer.** `confluent-kafka` confirms writes through callbacks, so they have to be connected to the event loop. We will use the regular `Producer` with a poll thread. A background thread polls the producer, and each confirmation resolves an asyncio future through `loop.call_soon_threadsafe`.

**Why not `AIOProducer`.** It returns a future directly, but it can't send headers, and we need them for the correlation ID and receive time. Putting those in an envelope around the message would mean `hl7.raw` no longer holds the bytes exactly as the sender sent them, which we want for replay and debugging. By default it also holds messages back to batch them (1,000 messages or 1 s of inactivity), which would delay every ACK.

## Tradeoffs

- **We write the bridge between Kafka and the event loop.** It's a small amount of code, but it runs on two threads, so mistakes there are hard to see. The delivery callback must never touch the event loop directly, only through `call_soon_threadsafe`.
- **One blocking call stalls every connection.** Anything slow, such as a synchronous Kafka call, must run in a thread with `asyncio.to_thread`. This includes `FakeKafka.write` in the tests.
- **A timeout stops our wait, not the write.** Kafka may still store the message later. We set the producer's `delivery.timeout.ms` to about 5 s, so the producer gives up close to when we reply AR. A late write becomes a duplicate (ADR 0001).
- **The tests run the event loop in a background thread.** The listener spec tests use plain sockets, so `run_listener` starts the loop in a thread and yields the address once it's listening.
- **One event loop uses one CPU core.** This is fine while the work is mostly waiting. If parsing becomes the bottleneck under load, we'd need more processes. The Weekend 2 load test will show this.
