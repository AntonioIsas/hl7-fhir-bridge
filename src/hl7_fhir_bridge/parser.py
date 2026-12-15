"""Parse and validate raw ADT^A01 and ADT^A08 messages.

Not started.

Open questions:
- Which fields are required, and what happens when one is missing?
- Which character set applies (MSH-18), and what if the bytes don't match it?
- Does the rest of the pipeline see ``hl7`` library objects or our own types?
"""
