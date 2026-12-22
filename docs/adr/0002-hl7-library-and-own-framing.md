# 0002: Use the hl7 library for parsing and ACKs, and write MLLP framing ourselves

- Status: accepted
- Date: 2026-12-20

## Context

The bridge has to frame MLLP, parse HL7 v2 messages and build ACKs.

The `hl7` library (0.6.x), already a dependency, offers all three: `hl7.parse`, `Message.create_ack` and the `hl7.mllp` streams.

ADR 0001 sets rules for each connection: close it when a message goes over the size limit, close it when a started message isn't finished within 30 s, and keep idle connections open.

## Options

- **A. Use the library for everything.** Least code to write, but its MLLP reader has to follow ADR 0001's connection rules.
- **B. Write everything ourselves.** Full control, but HL7 parsing has many edge cases: components, repetitions, escape sequences and custom separators.
- **C. Split.** Use the library for parsing and ACKs, and write the MLLP framing ourselves.

## Decision

We will use `hl7` for parsing and ACKs, and write the MLLP framing ourselves (option C).

**Parsing.** `hl7.parse` handles the HL7 edge cases. It raises `ParseException` when a message doesn't start with a valid header, which gives us the "MSH unreadable" case from ADR 0001.

**ACKs.** `build_ack` wraps `Message.create_ack`. `create_ack` needs a parsed message, so for an unreadable MSH `build_unreadable_ack` calls `build_ack` with a minimal default header and the code AR.

**Framing.** Our own `MllpDecoder` takes bytes and returns complete messages, without touching the socket. The listener applies the size limit and the frame timeout.

**Why not A.** The `hl7.mllp` reader breaks two rules from ADR 0001:
- Its timeout covers the whole wait for a message, including idle time, so it would drop idle connections after 30 s.
- When a message goes over the size limit, it keeps reading and discarding bytes until the end marker, instead of closing the connection.

**Why not B.** Parsing is where the edge cases are, and the library already handles them.

## Tradeoffs

- **We maintain the framing code.** It's small and has its own spec tests, but bugs in it are ours.
- **The library has no type hints.** mypy can't check how we call it.
- **The library parses text, not bytes.** We decode the bytes before parsing, so choosing the character set (MSH-18) is our job.
- **The unreadable-MSH reply is generic.** It's built from a default header, so it can't echo a control ID or name the real sender.
