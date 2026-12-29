"""Read the Kafka key of a message: the patient's ID and who issued it.

Decided in ``docs/adr/0004-kafka-key-and-headers.md``.
Expected behaviour: ``tests/spec/test_patient_key.py``.
"""

import hl7


class MissingPatientKeyError(ValueError):
    """The message has no usable patient ID. Reply AR (ADR 0004)."""


def parse_msh_and_pid(raw_msg: bytes) -> hl7.Message | None:
    """Extracts only MSH and PID lines from raw HL7 bytes and parses
    them into a minimal hl7.Message."""
    lines = raw_msg.lstrip(b"\r\n").split(b"\r")

    kept_segments: list[bytes] = []
    has_msh = False
    has_pid = False
    first_separator = b""
    for line in lines:
        if line.startswith(b"MSH"):
            kept_segments.append(line)
            has_msh = True
            first_separator = line[3:4]
        elif line.startswith(b"PID" + first_separator):
            kept_segments.append(line)
            has_pid = True

        if has_msh and has_pid:
            break

    if not (has_msh and has_pid):
        return None

    return hl7.parse(b"\r".join(kept_segments), encoding="latin-1")


def read_patient_key(message: bytes) -> bytes:
    """Return the key, e.g. ``b"SYNTH_HOSP|MRN10001"``. The message must have a readable MSH.

    Raises ``MissingPatientKeyError`` if there is no key.
    """

    hl7_message = parse_msh_and_pid(message)
    if not hl7_message:
        raise MissingPatientKeyError

    sending_facility = _clean(hl7_message.extract_field("MSH", 1, 4, 1, 1))

    try:
        patient_ids = hl7_message.segment("PID")[3]
    except IndexError as err:
        raise MissingPatientKeyError from err

    patient_key: tuple[str, str] | None = None
    for rep in patient_ids:
        if isinstance(rep, str):
            if not patient_key:
                id_num = _clean(rep)
                if id_num:
                    patient_key = (id_num, "")
            continue

        id_num = _clean(rep(1))
        id_issuer = _clean(rep(4)) if len(rep) > 3 else ""
        id_type = _clean(rep(5)) if len(rep) > 4 else ""

        if id_type == "MR" and id_num:
            patient_key = (id_num, id_issuer)
            break

        if not patient_key and id_num:
            patient_key = (id_num, id_issuer)

    if patient_key:
        _id, _issuer = patient_key
        issuer = _issuer or sending_facility
        if issuer:
            return "|".join([issuer, _id]).encode("latin-1")
        return _id.encode("latin-1")
    raise MissingPatientKeyError


def _clean(value: object) -> str:
    """Return the text of an HL7 value. Blank and the HL7 null ("") both count as empty."""
    text = str(value).strip()
    return "" if text == '""' else text
