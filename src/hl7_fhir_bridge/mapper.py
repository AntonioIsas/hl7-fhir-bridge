"""Map a parsed ADT message to FHIR Patient and Encounter.

Not started.

Open questions:
- FHIR version: ``fhir.resources`` defaults to R5, while HAPI serves R4 by default.
- In an update, does an empty HL7 field differ from an explicit null (``""``)?
- How are PV1-2, PID-8 and local timestamps translated to FHIR codes and instants?
"""
