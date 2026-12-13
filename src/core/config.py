from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    stream_backend: Literal["memory", "kafka"] = "memory"
    kafka_bootstrap_servers: str = "localhost:19092"
    dispatcher_mode: Literal["live", "dry_run"] = "dry_run"
    sre_agent_url: str = "http://127.0.0.1:8002/incidents"

    queue_max_size: int = 5000
    max_batch_size: int = 500
    max_event_age_seconds: float = 300.0

    warmup_events: int = 30
    ewma_alpha: float = 0.08
    anomaly_z_threshold: float = 3.0
    clean_baseline_z_cap: float = 1.5
    cooldown_seconds: float = 300.0


settings = Settings()
