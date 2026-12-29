# 0004: Key hl7.raw by patient, and put the correlation ID in a header

- Status: accepted
- Date: 2026-12-26

## Context

Kafka only keeps order within a partition, and the message key chooses the partition. A patient's A08 must not be read before their A01, so both need the same key.

The listener has to know the key before it writes, but it must not parse the whole message: that can take 1 to 2 s for 1 MB and would block the event loop (ADR 0003).

PID-3 can hold several IDs, and nothing guarantees that a sender always lists them in the same order. Two hospitals can also use the same ID for different patients.

The value holds the bytes exactly as the sender sent them (ADR 0003), so anything we add goes in headers.

## Options

For the key:

- **A. No key.** Load spreads evenly, but there is no ordering.
- **B. Control ID (MSH-10).** Different for each message, so it gives no ordering either.
- **C. Sending facility (MSH-4).** Keeps everything from a sender in order, but puts a whole hospital on one partition.
- **D. Visit number (PV1-19).** Keeps a visit in order, but two visits of the same patient can update the same Patient out of order.
- **E. Patient ID (PID-3).** Keeps all of a patient's messages from a sender in order, and spreads patients across partitions.

## Decision

We will use the patient ID as the key (option E).

**Which ID.** The first PID-3 repetition with type `MR` (PID-3.5) and a non-empty ID. If there is none, the first repetition with a non-empty ID.

**Key format.** `<assigning authority>|<ID>`, from PID-3.4 and PID-3.1, for example `SYNTH_HOSP|MRN10001`. If PID-3.4 is empty, we use the sending facility (MSH-4) instead. Both fields are optional in HL7 2.5, so if both are empty the key is the ID alone, for example `MRN10001`.

**No usable ID.** PID-3 and its first component are required in HL7 2.5. An ID that is blank or the HL7 null (`""`) counts as empty. If no repetition has an ID, or there is no PID segment, we reply AR with error 101 (required field missing), don't store the message, and keep the connection open (see the table in ADR 0001). The checks on the MSH come first.

**Reading it.** We cut the MSH and PID segments out of the message and parse only those two. The MSH is needed because it defines the separators, and it holds MSH-4.

**Correlation ID.** A UUID generated when the message is received, sent in the `correlation-id` header. MSH-10 is only unique within a sender, and a resend normally repeats it, so it can't tell two receipts apart.

**Receive time.** We use the Kafka record timestamp, which the producer sets when it sends the message, right after receiving it. No header is needed.

## Tradeoffs

- **No ordering between senders.** The same patient has a different key at each sender, so two consumers could create that patient at the same time. Patient matching has to handle it.
- **The key depends on consistent senders.** If a sender only sometimes fills in PID-3.4, or only sometimes sends the `MR` ID, one patient gets two keys and loses ordering.
- **An ID alone can be shared.** Without an issuer or a sending facility, two patients with the same ID get the same key. That only puts them on the same partition, so ordering still holds, but patient matching must not treat the key as an identity.
- **AR isn't strictly the standard code here.** In original mode, AE is the reply for errors in the message content. We don't send AE (ADR 0001), and MSH-10 already works this way. The error code tells the sender not to retry.
- **The timestamp belongs to the record.** A message copied to another topic gets a new timestamp, so the dead-letter topic must keep the original topic, partition, offset and timestamp.
- **Partitions can't be added freely.** Changing the number of partitions moves keys, so a patient's new messages can be read before their old ones. The old messages must be consumed first.
- **Ordering depends on producer settings.** A retry can reorder messages unless `enable.idempotence` is on.
- **`hl7.raw` must never be compacted.** Compaction would keep only each patient's latest message and delete the rest. The topic needs `cleanup.policy=delete`.
- **The key is patient data.** It must not appear in logs, metrics or error messages.
- **A huge PID segment is still slow to parse.** We accept this, since the message size limit bounds it.
