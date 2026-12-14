"""Tests for BgeM3Embedder ONNX-INT8 / PyTorch backend selection, lazy imports, and parity."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import numpy as np
import pytest

from app.config import Settings, settings
from app.pipeline.dedup_cluster import ONNX_INT8_MODEL_FILENAME, BgeM3Embedder


def test_config_embedder_defaults_and_gitignore() -> None:
    """Settings expose EMBEDDER_BACKEND/EMBEDDER_ONNX_DIR defaults and .gitignore ignores .onnx."""
    fresh = Settings(_env_file=None)
    assert fresh.EMBEDDER_BACKEND == "auto"
    assert fresh.EMBEDDER_ONNX_DIR == (
        Path.home() / ".cache" / "news-pipeline" / "bge-m3-onnx-int8"
    )

    gitignore = Path(__file__).resolve().parents[1] / ".gitignore"
    assert gitignore.is_file()
    lines = {line.strip() for line in gitignore.read_text(encoding="utf-8").splitlines()}
    assert "*.onnx" in lines


def test_lazy_import_guarantee_in_clean_subprocess() -> None:
    """Importing app.main and instantiating BgeM3Embedder loads zero ML/ONNX modules."""
    script = (
        "import sys; "
        "import app.main; "
        "from app.pipeline.dedup_cluster import BgeM3Embedder; "
        "e = BgeM3Embedder(); "
        "_ = e.active_backend; "
        "forbidden = ('torch', 'transformers', 'sentence_transformers', 'gliner', "
        "'onnxruntime', 'onnx'); "
        "loaded = [m for m in forbidden if m in sys.modules]; "
        "assert not loaded, f'Unexpected modules loaded: {loaded}'"
    )
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"


def test_backend_selection_and_validation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Backend resolution handles auto, onnx_int8, pytorch, and invalid values."""
    with pytest.raises(ValueError, match="Unsupported embedder backend"):
        BgeM3Embedder(backend="invalid_backend")

    missing_dir = tmp_path / "does-not-exist"
    assert BgeM3Embedder(backend="auto", onnx_dir=missing_dir).active_backend == "pytorch"

    onnx_file = tmp_path / ONNX_INT8_MODEL_FILENAME
    onnx_file.write_bytes(b"stub-onnx")

    assert BgeM3Embedder(backend="auto", onnx_dir=tmp_path).active_backend == "onnx_int8"
    assert BgeM3Embedder(backend="pytorch", onnx_dir=tmp_path).active_backend == "pytorch"
    assert BgeM3Embedder(backend="onnx_int8", onnx_dir=tmp_path).active_backend == "onnx_int8"

    # Explicit onnx_int8 with missing model file must raise FileNotFoundError on load.
    explicit_missing = BgeM3Embedder(backend="onnx_int8", onnx_dir=missing_dir)
    assert explicit_missing.active_backend == "onnx_int8"
    with pytest.raises(FileNotFoundError):
        explicit_missing._ensure_model()

    # Settings defaults are respected when constructor args are omitted.
    monkeypatch.setattr(settings, "EMBEDDER_BACKEND", "pytorch")
    monkeypatch.setattr(settings, "EMBEDDER_ONNX_DIR", tmp_path)
    from_settings = BgeM3Embedder()
    assert from_settings.backend == "pytorch"
    assert from_settings.active_backend == "pytorch"
    assert from_settings.onnx_dir == tmp_path


def test_auto_fallback_to_pytorch_when_onnx_missing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """auto backend falls back to SentenceTransformer when model_int8.onnx is absent."""
    calls: list[tuple[str, str, int, bool]] = []

    class _FakeSentenceTransformer:
        def __init__(self, model_name: str, device: str = "cpu") -> None:
            self.model_name = model_name
            self.device = device
            self.max_seq_length = 0

        def encode(
            self,
            texts: list[str],
            *,
            normalize_embeddings: bool = True,
            show_progress_bar: bool = False,
        ) -> np.ndarray:
            calls.append((self.model_name, self.device, self.max_seq_length, normalize_embeddings))
            _ = show_progress_bar
            vecs = np.zeros((len(texts), 1024), dtype=np.float32)
            for idx in range(len(texts)):
                vecs[idx, idx % 1024] = 1.0
            return vecs

    monkeypatch.setitem(
        sys.modules,
        "sentence_transformers",
        SimpleNamespace(SentenceTransformer=_FakeSentenceTransformer),
    )

    embedder = BgeM3Embedder(backend="auto", onnx_dir=tmp_path / "missing")
    assert embedder.encode([]) == []
    assert calls == []

    vecs = embedder.encode(["Dhaka metro rail", "ঢাকা মেট্রোরেল"])
    assert len(vecs) == 2
    assert len(vecs[0]) == 1024
    assert embedder.active_backend == "pytorch"
    assert calls == [("BAAI/bge-m3", "cpu", 512, True)]


def test_onnx_int8_backend_batches_and_preserves_order(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ONNX backend uses local tokenizer + InferenceSession and restores original order."""
    (tmp_path / ONNX_INT8_MODEL_FILENAME).write_bytes(b"fake-int8-onnx")
    recorded_batches: list[int] = []

    class _FakeTokenizer:
        @classmethod
        def from_pretrained(cls, path: str, *, local_files_only: bool = False) -> _FakeTokenizer:
            assert path == str(tmp_path)
            assert local_files_only is True
            return cls()

        def __call__(
            self,
            texts: list[str],
            *,
            padding: bool = True,
            truncation: bool = True,
            max_length: int = 512,
            return_tensors: str = "np",
        ) -> dict[str, np.ndarray]:
            assert padding is True
            assert truncation is True
            assert max_length == 512
            assert return_tensors == "np"
            # Encode each text's numeric tag (stored at prefix) into token id 0 so
            # the fake ORT session can emit a verifiable per-input vector.
            ids = np.zeros((len(texts), 4), dtype=np.int64)
            mask = np.ones((len(texts), 4), dtype=np.int64)
            for row, txt in enumerate(texts):
                tag = int(txt.split(":", 1)[0])
                ids[row, 0] = tag
            return {"input_ids": ids, "attention_mask": mask}

    class _FakeOrtSession:
        def __init__(
            self,
            model_path: str,
            *,
            sess_options: Any = None,
            providers: list[str] | None = None,
        ) -> None:
            assert model_path == str(tmp_path / ONNX_INT8_MODEL_FILENAME)
            assert providers == ["CPUExecutionProvider"]
            _ = sess_options

        def get_inputs(self) -> list[SimpleNamespace]:
            return [SimpleNamespace(name="input_ids"), SimpleNamespace(name="attention_mask")]

        def run(self, _output_names: Any, inputs: dict[str, np.ndarray]) -> list[np.ndarray]:
            input_ids = inputs["input_ids"]
            assert input_ids.dtype == np.int64
            recorded_batches.append(int(input_ids.shape[0]))
            out = np.zeros((input_ids.shape[0], 1024), dtype=np.float32)
            for row in range(input_ids.shape[0]):
                tag = int(input_ids[row, 0])
                out[row, tag % 1024] = 3.0
                out[row, (tag + 1) % 1024] = 4.0
            return [out]

    monkeypatch.setitem(
        sys.modules,
        "transformers",
        SimpleNamespace(AutoTokenizer=_FakeTokenizer),
    )
    monkeypatch.setitem(
        sys.modules,
        "onnxruntime",
        SimpleNamespace(
            SessionOptions=lambda: SimpleNamespace(),
            InferenceSession=_FakeOrtSession,
        ),
    )

    embedder = BgeM3Embedder(backend="auto", onnx_dir=tmp_path)
    # 20 items of varying lengths (triggers >1 batch and length-sorting reorder).
    texts = [f"{idx}:" + ("x" * ((20 - idx) * 3)) for idx in range(20)]
    vecs = embedder.encode(texts)

    assert embedder.active_backend == "onnx_int8"
    assert recorded_batches == [8, 8, 4]
    assert len(vecs) == 20
    for idx, vec in enumerate(vecs):
        arr = np.asarray(vec, dtype=np.float32)
        assert arr.shape == (1024,)
        assert np.isclose(np.linalg.norm(arr), 1.0, atol=1e-5)
        assert np.isclose(arr[idx], 0.6, atol=1e-5)
        assert np.isclose(arr[idx + 1], 0.8, atol=1e-5)


def test_onnx_int8_sets_graph_optimization_level_when_available(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_ensure_model sets ORT_ENABLE_ALL on SessionOptions when GraphOptimizationLevel exists."""
    (tmp_path / ONNX_INT8_MODEL_FILENAME).write_bytes(b"fake-int8-onnx")
    captured_sess_options: list[Any] = []

    class _FakeTokenizer:
        @classmethod
        def from_pretrained(cls, path: str, *, local_files_only: bool = False) -> _FakeTokenizer:
            assert path == str(tmp_path)
            assert local_files_only is True
            return cls()

    class _FakeOrtSession:
        def __init__(
            self,
            model_path: str,
            *,
            sess_options: Any = None,
            providers: list[str] | None = None,
        ) -> None:
            _ = (model_path, providers)
            captured_sess_options.append(sess_options)

    fake_ort = SimpleNamespace(
        GraphOptimizationLevel=SimpleNamespace(ORT_ENABLE_ALL="ORT_ENABLE_ALL_TOKEN"),
        SessionOptions=lambda: SimpleNamespace(),
        InferenceSession=_FakeOrtSession,
    )
    monkeypatch.setitem(
        sys.modules,
        "transformers",
        SimpleNamespace(AutoTokenizer=_FakeTokenizer),
    )
    monkeypatch.setitem(sys.modules, "onnxruntime", fake_ort)

    embedder = BgeM3Embedder(backend="onnx_int8", onnx_dir=tmp_path)
    embedder._ensure_model()

    assert len(captured_sess_options) == 1
    assert (
        captured_sess_options[0].graph_optimization_level
        == fake_ort.GraphOptimizationLevel.ORT_ENABLE_ALL
    )


_LIVE_ONNX_MODEL = settings.EMBEDDER_ONNX_DIR.expanduser() / ONNX_INT8_MODEL_FILENAME


@pytest.mark.skipif(
    not _LIVE_ONNX_MODEL.is_file(),
    reason=f"Live ONNX INT8 artifact not found at {_LIVE_ONNX_MODEL}",
)
def test_live_onnx_int8_vs_pytorch_parity() -> None:
    """Live ONNX-INT8 embeddings closely match PyTorch CPU across Bangla & English news."""
    samples = [
        "Dhaka Metro Rail resumes operations after a signalling glitch at Farmgate.",
        "Sylhet rivers Surma and Kushiyara cross danger levels amid monsoon downpours.",
        "ঢাকায় মেট্রোরেল চলাচল স্বাভাবিক হয়েছে, ফার্মগেট স্টেশনে ত্রুটি সমাধান।",
        "সিলেটে টানা বৃষ্টিতে সুরমা ও কুশিয়ারা নদীর পানি বিপৎসীমার ওপরে উঠেছে।",
    ]

    pt_embedder = BgeM3Embedder(backend="pytorch")
    ort_embedder = BgeM3Embedder(backend="onnx_int8")

    pt_vecs = np.asarray(pt_embedder.encode(samples), dtype=np.float32)
    ort_vecs = np.asarray(ort_embedder.encode(samples), dtype=np.float32)

    assert pt_vecs.shape == (len(samples), 1024)
    assert ort_vecs.shape == (len(samples), 1024)
    assert np.allclose(np.linalg.norm(ort_vecs, axis=-1), 1.0, atol=1e-4)

    cos_sims = np.sum(pt_vecs * ort_vecs, axis=-1)
    assert float(np.mean(cos_sims)) >= 0.985
    assert float(np.min(cos_sims)) >= 0.97
