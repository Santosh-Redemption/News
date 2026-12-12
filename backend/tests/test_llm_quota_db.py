"""Unit tests for LlmModelDailyUsage ORM, migration 0009, and quota repository helpers."""

from __future__ import annotations

import importlib.util
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

from alembic.config import Config
from alembic.operations import Operations
from alembic.runtime.migration import MigrationContext
from alembic.script import ScriptDirectory
from sqlalchemy import BigInteger, Date, DateTime, Integer, Text
from sqlalchemy.dialects import postgresql

from app.db.models import Base, LlmModelDailyUsage
from app.db.repositories import (
    load_model_daily_usage,
    mark_model_daily_exhausted,
    record_model_daily_usage,
)

BACKEND_ROOT = Path(__file__).resolve().parents[1]
MIGRATION_0009_PATH = (
    BACKEND_ROOT / "alembic" / "versions" / "0009_llm_model_daily_usage.py"
)


class _FakeResult:
    def __init__(self, rows: list[tuple[Any, ...]] | None = None) -> None:
        self._rows = list(rows or [])

    def all(self) -> list[tuple[Any, ...]]:
        return list(self._rows)


class _RecordingAsyncSession:
    """Mock AsyncSession that records statements/params and simulates keyed rows."""

    def __init__(self) -> None:
        self.executed: list[tuple[Any, dict[str, Any] | None]] = []
        self.rows: dict[tuple[date, str, str, str], dict[str, Any]] = {}

    async def execute(
        self,
        stmt: Any,
        params: dict[str, Any] | None = None,
    ) -> _FakeResult:
        self.executed.append((stmt, params))
        sql = str(
            stmt.compile(
                dialect=postgresql.dialect(),
                compile_kwargs={"literal_binds": False},
            )
        )
        compiled_params = (
            dict(params)
            if params is not None
            else dict(stmt.compile(dialect=postgresql.dialect()).params)
        )

        if sql.lstrip().upper().startswith("SELECT"):
            target_date = compiled_params["usage_date_pt_1"]
            target_profile = compiled_params["profile_1"]
            target_fp = compiled_params["key_fingerprint_1"]
            matched = [
                (row["model"], row["calls"], row["exhausted_until"])
                for (d, p, fp, _m), row in self.rows.items()
                if (d, p, fp) == (target_date, target_profile, target_fp)
            ]
            return _FakeResult(matched)

        assert params is not None
        key = (
            params["usage_date_pt"],
            params["profile"],
            params["key_fingerprint"],
            params["model"],
        )
        existing = self.rows.get(key)
        if "exhausted_until" in params:
            incoming_until = params["exhausted_until"]
            if existing is None:
                self.rows[key] = {
                    "model": params["model"],
                    "calls": 0,
                    "prompt_tokens": 0,
                    "completion_tokens": 0,
                    "exhausted_until": incoming_until,
                }
            else:
                prev_until = existing["exhausted_until"]
                existing["exhausted_until"] = (
                    incoming_until
                    if prev_until is None
                    else max(prev_until, incoming_until)
                )
            return _FakeResult()

        if existing is None:
            self.rows[key] = {
                "model": params["model"],
                "calls": 1,
                "prompt_tokens": params["prompt_tokens"],
                "completion_tokens": params["completion_tokens"],
                "exhausted_until": None,
            }
        else:
            existing["calls"] += 1
            existing["prompt_tokens"] += params["prompt_tokens"]
            existing["completion_tokens"] += params["completion_tokens"]
        return _FakeResult()


def test_llm_model_daily_usage_orm_metadata_and_pk() -> None:
    table = LlmModelDailyUsage.__table__
    assert table.name == "llm_model_daily_usage"
    assert "llm_model_daily_usage" in Base.metadata.tables

    pk_cols = tuple(col.name for col in table.primary_key.columns)
    assert pk_cols == ("usage_date_pt", "profile", "key_fingerprint", "model")

    expected_columns = {
        "usage_date_pt",
        "profile",
        "key_fingerprint",
        "model",
        "calls",
        "prompt_tokens",
        "completion_tokens",
        "exhausted_until",
        "updated_at",
    }
    assert set(table.columns.keys()) == expected_columns

    assert isinstance(table.c.usage_date_pt.type, Date)
    assert isinstance(table.c.profile.type, Text)
    assert isinstance(table.c.key_fingerprint.type, Text)
    assert isinstance(table.c.model.type, Text)
    assert isinstance(table.c.calls.type, Integer)
    assert isinstance(table.c.prompt_tokens.type, BigInteger)
    assert isinstance(table.c.completion_tokens.type, BigInteger)
    assert isinstance(table.c.exhausted_until.type, DateTime)
    assert table.c.exhausted_until.type.timezone is True
    assert table.c.exhausted_until.nullable is True
    assert isinstance(table.c.updated_at.type, DateTime)
    assert table.c.updated_at.type.timezone is True
    assert table.c.updated_at.nullable is False
    assert table.c.updated_at.server_default is not None

    for counter_col in ("calls", "prompt_tokens", "completion_tokens"):
        col = table.c[counter_col]
        assert col.nullable is False
        assert col.default is not None and col.default.arg == 0
        assert col.server_default is not None


def test_alembic_0009_revision_chain_and_ddl() -> None:
    assert MIGRATION_0009_PATH.exists()

    alembic_cfg = Config(str(BACKEND_ROOT / "alembic.ini"))
    alembic_cfg.set_main_option("script_location", str(BACKEND_ROOT / "alembic"))
    script_dir = ScriptDirectory.from_config(alembic_cfg)

    heads = script_dir.get_heads()
    assert len(heads) == 1
    assert "0009" in {r.revision for r in script_dir.walk_revisions()}

    rev_0009 = script_dir.get_revision("0009")
    assert rev_0009 is not None
    assert rev_0009.down_revision == "0008"
    assert script_dir.get_revision("0008") is not None

    spec = importlib.util.spec_from_file_location("mig_0009", MIGRATION_0009_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    assert mod.revision == "0009"
    assert mod.down_revision == "0008"

    upgrade_sql_chunks: list[str] = []
    upgrade_ctx = MigrationContext.configure(
        dialect_name="postgresql",
        opts={
            "as_sql": True,
            "output_buffer": _ListBuffer(upgrade_sql_chunks),
        },
    )
    with Operations.context(upgrade_ctx):
        mod.upgrade()
    upgrade_sql = "".join(upgrade_sql_chunks)
    assert "CREATE TABLE llm_model_daily_usage" in upgrade_sql
    assert "PRIMARY KEY (usage_date_pt, profile, key_fingerprint, model)" in upgrade_sql
    assert "exhausted_until TIMESTAMP WITH TIME ZONE" in upgrade_sql
    assert "updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL" in upgrade_sql

    downgrade_sql_chunks: list[str] = []
    downgrade_ctx = MigrationContext.configure(
        dialect_name="postgresql",
        opts={
            "as_sql": True,
            "output_buffer": _ListBuffer(downgrade_sql_chunks),
        },
    )
    with Operations.context(downgrade_ctx):
        mod.downgrade()
    downgrade_sql = "".join(downgrade_sql_chunks)
    assert "DROP TABLE llm_model_daily_usage" in downgrade_sql


class _ListBuffer:
    def __init__(self, chunks: list[str]) -> None:
        self._chunks = chunks

    def write(self, data: str) -> None:
        self._chunks.append(data)

    def flush(self) -> None:
        return None


async def test_repository_sql_parameter_binding_and_conflict_clauses() -> None:
    session = _RecordingAsyncSession()
    pt_day = date(2026, 12, 9)
    midnight_utc = datetime(2026, 12, 10, 8, 0, tzinfo=UTC)

    await record_model_daily_usage(
        session,  # type: ignore[arg-type]
        usage_date_pt=pt_day,
        profile="free",
        key_fingerprint="abcdef012345",
        model="gemini/gemini-3.5-flash-lite",
        prompt_tokens=901,
        completion_tokens=413,
    )
    usage_stmt, usage_params = session.executed[-1]
    usage_sql = str(usage_stmt)
    assert "INSERT INTO llm_model_daily_usage" in usage_sql
    assert (
        "ON CONFLICT (usage_date_pt, profile, key_fingerprint, model) DO UPDATE"
        in usage_sql
    )
    assert "calls = llm_model_daily_usage.calls + 1" in usage_sql
    assert (
        "llm_model_daily_usage.prompt_tokens + EXCLUDED.prompt_tokens" in usage_sql
    )
    assert (
        "llm_model_daily_usage.completion_tokens + EXCLUDED.completion_tokens"
        in usage_sql
    )
    assert "exhausted_until" not in usage_sql
    assert usage_params == {
        "usage_date_pt": pt_day,
        "profile": "free",
        "key_fingerprint": "abcdef012345",
        "model": "gemini/gemini-3.5-flash-lite",
        "prompt_tokens": 901,
        "completion_tokens": 413,
    }

    await mark_model_daily_exhausted(
        session,  # type: ignore[arg-type]
        usage_date_pt=pt_day,
        profile="free",
        key_fingerprint="abcdef012345",
        model="gemini/gemini-3.5-flash-lite",
        exhausted_until=midnight_utc,
    )
    ex_stmt, ex_params = session.executed[-1]
    ex_sql = str(ex_stmt)
    assert "INSERT INTO llm_model_daily_usage" in ex_sql
    assert "ON CONFLICT (usage_date_pt, profile, key_fingerprint, model) DO UPDATE" in ex_sql
    assert "GREATEST" in ex_sql
    assert ex_params == {
        "usage_date_pt": pt_day,
        "profile": "free",
        "key_fingerprint": "abcdef012345",
        "model": "gemini/gemini-3.5-flash-lite",
        "exhausted_until": midnight_utc,
    }

    loaded = await load_model_daily_usage(
        session,  # type: ignore[arg-type]
        usage_date_pt=pt_day,
        profile="free",
        key_fingerprint="abcdef012345",
    )
    load_stmt, _ = session.executed[-1]
    compiled_load = load_stmt.compile(dialect=postgresql.dialect())
    assert "llm_model_daily_usage.usage_date_pt" in str(compiled_load)
    assert "llm_model_daily_usage.profile" in str(compiled_load)
    assert "llm_model_daily_usage.key_fingerprint" in str(compiled_load)
    assert loaded == {"gemini/gemini-3.5-flash-lite": (1, midnight_utc)}


async def test_repository_upsert_isolation_across_date_profile_key_and_model() -> None:
    session = _RecordingAsyncSession()
    day1 = date(2026, 12, 9)
    day2 = date(2026, 12, 10)
    t1 = datetime(2026, 12, 10, 8, 0, tzinfo=UTC)
    t2 = t1 + timedelta(minutes=30)

    # Accumulate calls + exhaustion on free key A, day 1.
    await record_model_daily_usage(
        session,  # type: ignore[arg-type]
        usage_date_pt=day1,
        profile="free",
        key_fingerprint="key_fp_aaaa11",
        model="gemini/gemini-3.5-flash-lite",
        prompt_tokens=100,
        completion_tokens=50,
    )
    await record_model_daily_usage(
        session,  # type: ignore[arg-type]
        usage_date_pt=day1,
        profile="free",
        key_fingerprint="key_fp_aaaa11",
        model="gemini/gemini-3.5-flash-lite",
        prompt_tokens=200,
        completion_tokens=75,
    )
    await mark_model_daily_exhausted(
        session,  # type: ignore[arg-type]
        usage_date_pt=day1,
        profile="free",
        key_fingerprint="key_fp_aaaa11",
        model="gemini/gemini-3.5-flash-lite",
        exhausted_until=t2,
    )
    # Earlier exhausted_until should not shorten an already-later lock.
    await mark_model_daily_exhausted(
        session,  # type: ignore[arg-type]
        usage_date_pt=day1,
        profile="free",
        key_fingerprint="key_fp_aaaa11",
        model="gemini/gemini-3.5-flash-lite",
        exhausted_until=t1,
    )
    # Different model in the same scope stays independent and unexhausted.
    await record_model_daily_usage(
        session,  # type: ignore[arg-type]
        usage_date_pt=day1,
        profile="free",
        key_fingerprint="key_fp_aaaa11",
        model="gemini/gemma-4-31b-it",
        prompt_tokens=500,
        completion_tokens=200,
    )

    free_key_a_day1 = await load_model_daily_usage(
        session,  # type: ignore[arg-type]
        usage_date_pt=day1,
        profile="free",
        key_fingerprint="key_fp_aaaa11",
    )
    assert free_key_a_day1 == {
        "gemini/gemini-3.5-flash-lite": (2, t2),
        "gemini/gemma-4-31b-it": (1, None),
    }

    # Switching profile to "paid" (even with the same key & date) is completely isolated.
    paid_same_key_day1 = await load_model_daily_usage(
        session,  # type: ignore[arg-type]
        usage_date_pt=day1,
        profile="paid",
        key_fingerprint="key_fp_aaaa11",
    )
    assert paid_same_key_day1 == {}

    # Switching API key fingerprint on "free" is completely isolated.
    free_key_b_day1 = await load_model_daily_usage(
        session,  # type: ignore[arg-type]
        usage_date_pt=day1,
        profile="free",
        key_fingerprint="key_fp_bbbb22",
    )
    assert free_key_b_day1 == {}

    # Rolling over to the next Pacific day is completely isolated.
    free_key_a_day2 = await load_model_daily_usage(
        session,  # type: ignore[arg-type]
        usage_date_pt=day2,
        profile="free",
        key_fingerprint="key_fp_aaaa11",
    )
    assert free_key_a_day2 == {}

    # Recording negative token counts clamps safely to 0 without raising.
    await record_model_daily_usage(
        session,  # type: ignore[arg-type]
        usage_date_pt=day2,
        profile="free",
        key_fingerprint="key_fp_aaaa11",
        model="gemini/gemini-3.5-flash-lite",
        prompt_tokens=-5,
        completion_tokens=-10,
    )
    _, clamped_params = session.executed[-1]
    assert clamped_params is not None
    assert clamped_params["prompt_tokens"] == 0
    assert clamped_params["completion_tokens"] == 0

    # Marking exhaustion on a brand-new row initializes calls=0 and sets exhausted_until.
    await mark_model_daily_exhausted(
        session,  # type: ignore[arg-type]
        usage_date_pt=day2,
        profile="free",
        key_fingerprint="key_fp_bbbb22",
        model="gemini/gemini-3.1-flash-lite",
        exhausted_until=t2,
    )
    brand_new_exhausted = await load_model_daily_usage(
        session,  # type: ignore[arg-type]
        usage_date_pt=day2,
        profile="free",
        key_fingerprint="key_fp_bbbb22",
    )
    assert brand_new_exhausted == {"gemini/gemini-3.1-flash-lite": (0, t2)}
