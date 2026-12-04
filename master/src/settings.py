from __future__ import annotations

from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

MASTER_DIR = Path(__file__).resolve().parent.parent


class Settings(BaseSettings):

    model_config = SettingsConfigDict(
        env_file=MASTER_DIR / ".env", env_file_encoding="utf-8", extra="ignore"
    )

    master_port: int = Field(default=8000, validation_alias="MASTER_PORT")
    log_level: str = Field(default="INFO", validation_alias="LOG_LEVEL")

    query_service_url: str = Field(default="http://localhost:8001", validation_alias="QUERY_SERVICE_URL")
    rag_service_url: str = Field(default="http://localhost:8002", validation_alias="RAG_SERVICE_URL")
    mock_services: bool = Field(default=False, validation_alias="MOCK_SERVICES")
    http_timeout_seconds: float = Field(default=30.0, validation_alias="HTTP_TIMEOUT_SECONDS")
    telemetry_service_url: str = Field(default="http://localhost:8003", validation_alias="TELEMETRY_SERVICE_URL")
    anomaly_enabled: bool = Field(default=True, validation_alias="ANOMALY_ENABLED")
    log_lookback: str = Field(default="now-1h", validation_alias="LOG_LOOKBACK")
    incidents_kept: int = Field(default=50, validation_alias="INCIDENTS_KEPT")

    openai_api_key: str = Field(default="", validation_alias="OPENAI_API_KEY")
    openai_base_url: str = Field(default="https://api.groq.com/openai/v1", validation_alias="OPENAI_BASE_URL")
    openai_model_name: str = Field(default="openai/gpt-oss-20b", validation_alias="OPENAI_MODEL_NAME")
    llm_timeout_seconds: float = Field(default=45.0, validation_alias="LLM_TIMEOUT_SECONDS")

    @property
    def llm_configured(self) -> bool:
        return bool(self.openai_api_key) or any(h in self.openai_base_url for h in ("localhost", "127.0.0.1", "ollama"))

    redis_url: str = Field(default="redis://localhost:6379/0", validation_alias="REDIS_URL")
    session_ttl_seconds: int = Field(default=7200, validation_alias="SESSION_TTL_SECONDS")
    max_synthesis_tokens: int = Field(default=6000, validation_alias="MAX_SYNTHESIS_TOKENS")
    topology_path: Path = Field(default=MASTER_DIR / "config" / "topology.json", validation_alias="TOPOLOGY_CONFIG_PATH")
