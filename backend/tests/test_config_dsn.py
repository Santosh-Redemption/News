"""Unit tests for DSN normalization and contract directory fallback in Settings."""

from pathlib import Path

import pytest

from app.config import Settings, _resolve_default_contract_dir


@pytest.mark.parametrize(
    ("raw_url", "expected_async", "expected_pg"),
    [
        (
            "postgres://postgres:secret@host.proxy.rlwy.net:12345/postgres",
            "postgresql+asyncpg://postgres:secret@host.proxy.rlwy.net:12345/postgres",
            "postgresql://postgres:secret@host.proxy.rlwy.net:12345/postgres",
        ),
        (
            "postgresql://postgres:secret@paradedb.railway.internal:5432/postgres",
            "postgresql+asyncpg://postgres:secret@paradedb.railway.internal:5432/postgres",
            "postgresql://postgres:secret@paradedb.railway.internal:5432/postgres",
        ),
        (
            "postgresql+asyncpg://postgres:secret@localhost:5433/postgres",
            "postgresql+asyncpg://postgres:secret@localhost:5433/postgres",
            "postgresql://postgres:secret@localhost:5433/postgres",
        ),
    ],
)
def test_dsn_normalization(
    raw_url: str,
    expected_async: str,
    expected_pg: str,
) -> None:
    """Ensure postgres://, postgresql://, and postgresql+asyncpg:// normalize cleanly."""
    cfg = Settings(_env_file=None, DATABASE_URL=raw_url)
    assert cfg.ASYNC_DATABASE_URL == expected_async
    assert cfg.PG_DSN == expected_pg


def test_contract_dir_falls_back_to_seed_when_master_plan_missing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fall back to backend/seed when master_plan/contracts/news_map/geo_codes.json is absent."""
    fake_config = tmp_path / "news" / "backend" / "app" / "config.py"
    fake_config.parent.mkdir(parents=True)
    fake_config.touch()

    import app.config as config_mod

    monkeypatch.setattr(config_mod, "__file__", str(fake_config))
    assert _resolve_default_contract_dir() == tmp_path / "news" / "backend" / "seed"


def test_contract_dir_handles_shallow_docker_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Handle shallow container paths like /app/app/config.py without IndexError."""
    import app.config as config_mod

    monkeypatch.setattr(config_mod, "__file__", "/app/app/config.py")
    assert _resolve_default_contract_dir() == Path("/app/seed")
