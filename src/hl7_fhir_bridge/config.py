"""Runtime settings, read from ``BRIDGE_*`` environment variables.

Defaults match the ports published by ``docker-compose.yml``.
"""

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="BRIDGE_")

    mllp_host: str = "127.0.0.1"
    mllp_port: int = 2575  # IANA-registered port for HL7
    # Limits from ADR 0001.
    mllp_max_message_bytes: int = 1024 * 1024
    mllp_frame_timeout_seconds: float = 30.0  # from a frame's start to its end marker
    kafka_write_timeout_seconds: float = 5.0
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_raw_topic: str = "hl7.raw"
    fhir_base_url: str = "http://localhost:8080/fhir"
