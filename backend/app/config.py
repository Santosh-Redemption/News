"""Application settings and derived database connection strings."""

from pathlib import Path
from typing import Any, Literal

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
_DEFAULT_VECTOR_INDEX_CACHE_DIR = (
    Path.home() / ".cache" / "news-pipeline" / "cluster_vector_index"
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
    LLM_SUMMARY_CONCURRENCY: int = 0
    LLM_SUMMARY_BATCH_ITEMS: int = 0
    LLM_SUMMARY_BATCH_CHARS: int = 0
    LLM_SUMMARY_MAX_TOKENS: int = 0
    DAILY_LLM_BUDGET_USD: float = 2.0
    MAP_BASE_URL: str = "http://localhost:3000"
    NEWS_PORTAL_BASE_URL: str = "https://news.aparajeyo.com"
    CORS_ORIGINS: str = "http://localhost:3000,http://localhost:3001"
    CONTRACT_DIR: Path = _DEFAULT_CONTRACT_DIR
    EMBEDDER_BACKEND: str = "auto"
    EMBEDDER_ONNX_DIR: Path = _DEFAULT_EMBEDDER_ONNX_DIR
    VECTOR_INDEX_CACHE_DIR: Path = _DEFAULT_VECTOR_INDEX_CACHE_DIR
    VECTOR_INDEX_CACHE_ENABLED: bool = True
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

    def effective_summary_concurrency(self, profile: Any) -> int:
        """Return effective concurrent summary task count from env override or profile."""
        if self.LLM_SUMMARY_CONCURRENCY > 0:
            return max(1, int(self.LLM_SUMMARY_CONCURRENCY))
        return max(1, int(getattr(profile, "summary_concurrency", 1) or 1))

    def effective_summary_batch_limits(self, spec: Any) -> tuple[int, int]:
        """Return ``(max_items, max_chars)`` for multi-cluster/event summary batching."""
        items = (
            int(self.LLM_SUMMARY_BATCH_ITEMS)
            if self.LLM_SUMMARY_BATCH_ITEMS > 0
            else int(getattr(spec, "summary_max_batch_items", 1) or 1)
        )
        chars = (
            int(self.LLM_SUMMARY_BATCH_CHARS)
            if self.LLM_SUMMARY_BATCH_CHARS > 0
            else int(getattr(spec, "summary_max_batch_chars", 0) or 0)
        )
        if items > 1 and chars <= 0:
            chars = items * 4_000
        return (max(1, items), max(0, chars))

    def effective_summary_max_tokens(self, spec: Any, *, batch_size: int = 1) -> int | None:
        """Return explicit output-token cap scaled to batch size, or None when unset."""
        cap = getattr(spec, "summary_max_output_tokens", None)
        if cap is None:
            if self.LLM_PROFILE == "proxy" or self.LLM_SUMMARY_MAX_TOKENS <= 0:
                return None
            return int(self.LLM_SUMMARY_MAX_TOKENS)
        n = max(1, int(batch_size))
        if self.LLM_PROFILE == "proxy":
            dynamic_cap = min(int(cap), max(4096, n * 2400))
            if self.LLM_SUMMARY_MAX_TOKENS > 0:
                return min(int(cap), max(dynamic_cap, int(self.LLM_SUMMARY_MAX_TOKENS)))
            return dynamic_cap
        if self.LLM_SUMMARY_MAX_TOKENS > 0:
            return int(self.LLM_SUMMARY_MAX_TOKENS)
        return min(int(cap), max(2048, 1400 * n))


settings = Settings()
