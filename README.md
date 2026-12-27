# hl7-fhir-bridge

Event-driven HL7 v2 → FHIR bridge in Python: MLLP, Kafka, HAPI FHIR, dead-letter queue and replay. Synthetic data only.

**Status:** early development. The MLLP listener works and is covered by the spec tests: framing, ACK/NACK, size and time limits, and graceful shutdown. It is tested against a fake Kafka; the real producer, the consumer and the FHIR mapping are not implemented yet, so the bridge does not run end to end.

## Architecture (target)

```mermaid
flowchart LR
    S[HL7 sender] -- MLLP --> L[Listener]
    L -- ACK / NACK --> S
    L --> K[(Kafka: hl7.raw)]
    K --> P[Parser / validator]
    P --> M[Patient matching]
    M --> F[FHIR mapper]
    F --> H[(HAPI FHIR)]
    P -. failures .-> D[(Dead-letter topic)]
```

## Getting started

Needs Docker with Compose, GNU Make, curl and [uv](https://docs.astral.sh/uv/).

```bash
make install
make up
make check
```

`make help` lists the other targets.

| Service | Address |
| --- | --- |
| Kafka | `localhost:9092` |
| Kafdrop (Kafka web UI) | <http://localhost:9000> |
| HAPI FHIR | <http://localhost:8080/fhir> |
| Postgres | `localhost:5432` (`hapi` / `hapi`) |

## Design decisions

Recorded in [docs/adr](docs/adr/).

<!-- TODO: link each ADR once written. -->

## Performance

<!-- TODO (weekend 2): throughput and latency, with the setup used to measure them. -->

## Out of scope

<!-- TODO (weekend 3) -->

## Data

Every message in this repository is synthetic. See [tests/fixtures](tests/fixtures/README.md).

## License

[Apache 2.0](LICENSE)
