"""Resolve an inbound patient to a FHIR Patient, idempotently.

Not started.

Open questions:
- Which PID-3 repetition identifies the patient, and how does its assigning authority count?
- How do two concurrent messages for a new patient avoid creating it twice?
- What does an A08 do when no matching patient exists yet?
"""
