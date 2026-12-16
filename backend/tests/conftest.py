"""Pytest fixtures: LifespanManager async client, idempotent DB seeding, and fake NLP."""

import hashlib
from collections.abc import AsyncIterator
from typing import Any

import httpx
import numpy as np
import pytest
from asgi_lifespan import LifespanManager

from app.db.session import engine
from app.main import app
from app.scripts.seed_all import seed_all


class FakeEmbedder:
    """Deterministic 1024-dim L2-normalized fake embedder for fast offline tests."""

    dim = 1024

    def encode(
        self,
        sentences: str | list[str],
        *,
        normalize_embeddings: bool = True,
        **_kwargs: Any,
    ) -> np.ndarray:
        """Encode one or more strings into deterministic 1024-dim vectors."""
        single = isinstance(sentences, str)
        items = [sentences] if single else list(sentences)
        vecs = np.zeros((len(items), self.dim), dtype=np.float32)
        for row_idx, text in enumerate(items):
            tokens = text.lower().split() or [text.lower()]
            for tok in tokens:
                digest = hashlib.sha256(tok.encode("utf-8")).digest()
                idx = int.from_bytes(digest[:4], "little") % self.dim
                sign = 1.0 if (digest[4] & 1) == 0 else -1.0
                vecs[row_idx, idx] += sign
            if normalize_embeddings:
                norm = float(np.linalg.norm(vecs[row_idx]))
                if norm > 0.0:
                    vecs[row_idx] /= norm
                else:
                    vecs[row_idx, 0] = 1.0
        return vecs[0] if single else vecs


class FakeNer:
    """Deterministic lightweight NER stub for offline pipeline unit tests."""

    def predict_entities(
        self, text: str, labels: list[str] | None = None, **_kwargs: Any
    ) -> list[dict[str, Any]]:
        """Return deterministic mock entity spans matching common BD locations."""
        known_places = (
            "Dhaka",
            "Tangail",
            "Kalihati",
            "Jamuna Bridge",
            "Farmgate",
            "Cumilla",
            "Chattogram",
            "Companiganj",
            "Sylhet",
            "ঢাকা",
            "টাঙ্গাইল",
            "কালিহাতী",
            "যমুনা সেতু",
            "ফার্মগেট",
            "কুমিল্লা",
            "চট্টগ্রাম",
            "কোম্পানীগঞ্জ",
            "সিলেট",
        )
        allowed = set(labels or ["location", "place", "landmark"])
        results: list[dict[str, Any]] = []
        if not allowed:
            return results
        label = next(iter(allowed))
        for place in known_places:
            start = text.find(place)
            if start != -1:
                results.append(
                    {
                        "text": place,
                        "label": label,
                        "start": start,
                        "end": start + len(place),
                        "score": 0.95,
                    }
                )
        return results


@pytest.fixture
def fake_embedder() -> FakeEmbedder:
    """Provide fast deterministic fake bge-m3 embedder."""
    return FakeEmbedder()


@pytest.fixture
def fake_ner() -> FakeNer:
    """Provide fast deterministic fake GLiNER/mBERT NER stub."""
    return FakeNer()


_DB_SEEDED_ONCE = False


@pytest.fixture
async def seeded_db() -> AsyncIterator[None]:
    """Seed mock contract fixtures once per pytest session; dispose engine after every test."""
    global _DB_SEEDED_ONCE
    if not _DB_SEEDED_ONCE:
        await seed_all()
        _DB_SEEDED_ONCE = True
    try:
        yield
    finally:
        await engine.dispose()


@pytest.fixture
async def client(seeded_db: None) -> AsyncIterator[httpx.AsyncClient]:
    """Yield httpx AsyncClient wrapped in asgi-lifespan LifespanManager."""
    async with LifespanManager(app) as manager:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=manager.app),
            base_url="http://testserver",
        ) as async_client:
            yield async_client
