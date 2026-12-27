# 0001: Send the ACK after Kafka confirms the write

- Status: accepted
- Date: 2026-12-20

## Context

HAPI can be slow or unavailable, and messages can fail parsing.

We are implementing a buffer service that receives each message, so we never lose an acknowledged message and can reply to the sender before processing.

We assume senders use original mode (MSH-15 and MSH-16 empty), so enhanced mode is not available.

The ACK means we have received the message for processing. After an AA, the sender can drop the message, because we have it stored in Kafka.

## Options

- **A. On receipt.** Instant reply, but a message is lost if the listener crashes or Kafka fails before the write.
- **B. After Kafka confirms the write.** The sender gets a quick answer, an acknowledged message is never lost, and HAPI problems don't stop intake. But the message isn't processed yet, so it can still fail after we send AA.
- **C. After HAPI stores it.** It's simpler, follows the standard, and the sender learns of failures.

## Decision

We will send the ACK only after Kafka confirms the write (option B). This lets us reply once the message is secured in Kafka, and then send it to HAPI on demand.

**What AA means.** AA means the message is stored in Kafka, not that it was processed. This departs from original mode, where AA means the message was processed successfully. It matches enhanced mode's commit accept (CA), which we can't use because senders use original mode.

**No AE.** AE reports processing errors, and we are not processing at this point.

| Situation | Reply | Connection |
| --- | --- | --- |
| Valid message, Kafka confirms the write | AA | Stays open |
| A03 (not supported yet, but kept for later), Kafka confirms the write | AA; the consumer skips it | Stays open |
| Any other ADT event | AR with error 201 (unsupported event code) | Stays open |
| Any other message type, such as ORU | AR with error 200 (unsupported message type) | Stays open |
| Kafka is down, or the write isn't confirmed within 5 s | AR with error 207 (application internal error) | Stays open |
| Version (MSH-12) not accepted | AR with error 203 (unsupported version ID) | Stays open |
| Processing ID (MSH-11) not accepted | AR with error 202 (unsupported processing ID) | Stays open |
| MSH-10 (control ID) empty | AR with error 101 (required field missing), since the sender can't match an ACK without it | Stays open |
| No usable patient ID in PID-3, or no issuer for it (ADR 0004) | AR with error 101 (required field missing), since we can't choose a Kafka key without it | Stays open |
| MSH unreadable | AR, best effort (no control ID to echo) | Close after replying |
| Message over the size limit (configurable, default 1 MB), or end marker not received within 30 s of the start (configurable) | None | Close |

**Accepted values.** Message type ADT, with events A01, A03 and A08. Versions 2.5 and 2.5.1. Processing IDs P (production) and T (training); D (debugging) is rejected.

**Error codes.** Every AR carries its reason in the ERR segment (ERR-3, HL7 table 0357), using fixed text and never message content.

**Timeouts.** Senders commonly wait 10 to 30 s for an ACK, so we wait at most 5 s for Kafka. That leaves time to reply before the sender gives up.

**Shutdown.** When the listener stops, it finishes the message it is waiting on: it waits for Kafka, within the same 5 s, and sends the reply before closing. Idle connections close immediately. Dropping the message would also be safe, but the sender would send it again and we would store a duplicate.

**Why not A.** When we reply with an ACK, we want to confirm that the message is stored.

**Why not C.** The HAPI server could be down or slow to process.

## Tradeoffs

- **The sender doesn't learn about later failures.** In original mode AA normally means the message was processed. Here it only means it was stored, so a message can get an AA and then fail parsing or never reach HAPI. Finding those failures is our job: they go to a dead-letter topic, raise an alert, and can be replayed after a fix.
- **Duplicates.** If the listener dies after the write but before the AA, or a write succeeds after we timed out, the sender sends the message again and we store it twice. The consumer must be idempotent (separate ADR).
- **No intake while Kafka is down.** We reply AR and depend on the sender to keep the message and retry. A sender that treats AR as final will skip it, so this must be agreed with each sender.
- **AR has two meanings.** "Kafka is down" should be retried and "unsupported event" should not, but MSA-1 is the same. The error code tells them apart (207 can be retried, the others can't), but only for senders that read ERR. A sender that ignores it and retries every AR gets stuck on the first unsupported event, so senders must only send the events we accept.
- **Every ACK waits for Kafka.** Senders usually wait for each ACK before sending the next message, so write latency limits the throughput of each connection.
- **One broker means one copy.** Losing its disk loses acknowledged messages. That is acceptable for a local demo; production needs several brokers, with `acks=all` and `min.insync.replicas` of at least 2.
- **A broken message can loop.** If the MSH is unreadable we reply AR and close. A sender that keeps resending the same message will reconnect and be cut off again and again. A metric counting these closes makes the loop visible; we don't log the message content, since it may contain patient data.
