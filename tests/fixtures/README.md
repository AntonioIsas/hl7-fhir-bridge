# Fixtures

Hand-written HL7 v2.5.1 messages. Every name, identifier, address and phone number is invented.

| File | What it is |
| --- | --- |
| `adt_a01_admit.hl7` | Admission of patient `MRN10001`, visit `V20001` |
| `adt_a08_update.hl7` | Same patient and visit: new address, phone, middle name and bed |
| `adt_a08_unknown_patient.hl7` | Update for `MRN10002`, who has no earlier A01 |

HL7 v2 ends each segment with a carriage return (`\r`). These files use `\n` so they can be read and
diffed. The `load_hl7` test fixture and `scripts/send_mllp.py` convert them to `\r`.
