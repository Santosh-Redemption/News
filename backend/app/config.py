"""Application settings and derived database connection strings."""

from pathlib import Path
from typing import Literal

from pydantic import computed_field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


def _resolve_default_contract_dir() -> Path:
    """Resolve contract directory, falling back to backend/seed if master_plan is absent."""
    resolved = Path(__file__).resolve()
    if len(resolved.parents) > 3:
        candidate = resolved.parents[3] / "master_plan" / "contracts" / "news_map"
        if (candidate / "geo_codes.json").is_file():
            return candidate
    return resolved.parents[1] / "seed"


_DEFAULT_CONTRACT_DIR = _resolve_default_contract_dir()
_DEFAULT_EMBEDDER_ONNX_DIR = (
    Path.home() / ".cache" / "news-pipeline" / "bge-m3-onnx-int8"
)


class Settings(BaseSettings):
    """Runtime configuration loaded from environment variables or .env files."""

    DATABASE_URL: str = "postgresql+asyncpg://postgres:postgres@localhost:5433/postgres"
    LLM_PROFILE: Literal["free", "paid", "proxy"] = "paid"
    CLOUD_LLM_MODEL: str = "gemini/gemini-3.5-flash-lite"
    LLM_API_KEY: str = ""
    LLM_API_BASE: str = ""
    LLM_SUMMARIZER_MODEL: str = ""
    LLM_ALERT_MODEL: str = ""
    LLM_VERIFIER_MODEL: str = ""
    LLM_INSTRUCTOR_MODE: Literal["auto", "tools", "json", "md_json"] = "auto"
    DAILY_LLM_BUDGET_USD: float = 2.0
    MAP_BASE_URL: str = "http://localhost:3000"
    NEWS_PORTAL_BASE_URL: str = "https://news.aparajeyo.com"
    CORS_ORIGINS: str = "http://localhost:3000,http://localhost:3001"
    CONTRACT_DIR: Path = _DEFAULT_CONTRACT_DIR
    EMBEDDER_BACKEND: str = "auto"
    EMBEDDER_ONNX_DIR: Path = _DEFAULT_EMBEDDER_ONNX_DIR
    GREY_ZONE_VERIFIER: str = "hybrid"
    GREY_ZONE_LLM_ENABLED: bool = True
    STORE_RAW_HTML: bool = False
    PRUNE_ARTICLE_RETENTION_HOURS: int = 72
    PRUNE_OUTBOX_RETENTION_HOURS: int = 48
    PRUNE_CLUSTER_VECTOR_RETENTION_DAYS: int = 30
    ADMIN_API_KEY: str = ""
    EVENT_MONITORING_AFTER_HOURS: int = 48
    EVENT_ARCHIVE_AFTER_DAYS: int = 14

    model_config = SettingsConfigDict(
        env_file=(".env", "../.env"),
        env_file_encoding="utf-8",
        extra="ignore",
    )

    @field_validator("LLM_PROFILE", "LLM_INSTRUCTOR_MODE", mode="before")
    @classmethod
    def _normalize_llm_profile(cls, value: object) -> object:
        """Strip whitespace and lowercase enum settings before Literal validation."""
        if isinstance(value, str):
            return value.strip().lower()
        return value

    @computed_field
    @property
    def PG_DSN(self) -> str:
        """Return raw asyncpg DSN normalized to the postgresql:// scheme."""
        url = self.DATABASE_URL.strip()
        if url.startswith("postgresql+asyncpg://"):
            return f"postgresql://{url.removeprefix('postgresql+asyncpg://')}"
        if url.startswith("postgres://"):
            return f"postgresql://{url.removeprefix('postgres://')}"
        return url

    @computed_field
    @property
    def ASYNC_DATABASE_URL(self) -> str:
        """Return SQLAlchemy async engine URL normalized to postgresql+asyncpg://."""
        url = self.DATABASE_URL.strip()
        if url.startswith("postgres://"):
            return f"postgresql+asyncpg://{url.removeprefix('postgres://')}"
        if url.startswith("postgresql://"):
            return f"postgresql+asyncpg://{url.removeprefix('postgresql://')}"
        return url

    @property
    def cors_origins_list(self) -> list[str]:
        """Parse comma-separated CORS origins."""
        return [origin.strip() for origin in self.CORS_ORIGINS.split(",") if origin.strip()]

    @property
    def effective_llm_api_base(self) -> str | None:
        """Return configured API base, defaulting to local FreeLLMAPI on the proxy profile."""
        cleaned = self.LLM_API_BASE.strip().rstrip("/")
        if cleaned:
            return cleaned
        if self.LLM_PROFILE == "proxy":
            return "http://127.0.0.1:3010/v1"
        return None

    @property
    def llm_task_models(self) -> dict[str, str]:
        """Return configured per-task model overrides."""
        overrides: dict[str, str] = {}
        summarizer_model = self.LLM_SUMMARIZER_MODEL.strip()
        if summarizer_model:
            overrides["summarizer"] = summarizer_model
        alert_model = self.LLM_ALERT_MODEL.strip()
        if alert_model:
            overrides["alert_batch"] = alert_model
            overrides["alert_single"] = alert_model
        verifier_model = self.LLM_VERIFIER_MODEL.strip()
        if verifier_model:
            overrides["pair_verifier"] = verifier_model
        return overrides


settings = Settings()
