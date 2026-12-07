"""Application settings and derived database connection strings."""

from pathlib import Path

from pydantic import computed_field
from pydantic_settings import BaseSettings, SettingsConfigDict

_DEFAULT_CONTRACT_DIR = (
    Path(__file__).resolve().parents[3] / "master_plan" / "contracts" / "news_map"
)
_DEFAULT_EMBEDDER_ONNX_DIR = (
    Path.home() / ".cache" / "news-pipeline" / "bge-m3-onnx-int8"
)


class Settings(BaseSettings):
    """Runtime configuration loaded from environment variables or .env files."""

    DATABASE_URL: str = "postgresql+asyncpg://postgres:postgres@localhost:5433/postgres"
    CLOUD_LLM_MODEL: str = "gemini/gemini-3.5-flash-lite"
    LLM_API_KEY: str = ""
    DAILY_LLM_BUDGET_USD: float = 2.0
    MAP_BASE_URL: str = "http://localhost:3000"
    NEWS_PORTAL_BASE_URL: str = "https://news.aparajeyo.com"
    CORS_ORIGINS: str = "http://localhost:3000,http://localhost:3001"
    CONTRACT_DIR: Path = _DEFAULT_CONTRACT_DIR
    EMBEDDER_BACKEND: str = "auto"
    EMBEDDER_ONNX_DIR: Path = _DEFAULT_EMBEDDER_ONNX_DIR
    GREY_ZONE_VERIFIER: str = "hybrid"
    GREY_ZONE_LLM_ENABLED: bool = True

    model_config = SettingsConfigDict(
        env_file=(".env", "../.env"),
        env_file_encoding="utf-8",
        extra="ignore",
    )

    @computed_field
    @property
    def PG_DSN(self) -> str:
        """Return raw asyncpg DSN without the SQLAlchemy +asyncpg driver suffix."""
        return self.DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://")

    @computed_field
    @property
    def ASYNC_DATABASE_URL(self) -> str:
        """Alias for SQLAlchemy async engine URL."""
        return self.DATABASE_URL

    @property
    def cors_origins_list(self) -> list[str]:
        """Parse comma-separated CORS origins."""
        return [origin.strip() for origin in self.CORS_ORIGINS.split(",") if origin.strip()]


settings = Settings()
