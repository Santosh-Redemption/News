"""Export local BAAI/bge-m3 to INT8 dynamic-quantized ONNX and benchmark vs PyTorch CPU.

Usage:
    uv run python -m app.scripts.export_bge_m3_onnx
    uv run python -m app.scripts.export_bge_m3_onnx --benchmark
    uv run python -m app.scripts.export_bge_m3_onnx --benchmark-only
"""

from __future__ import annotations

import argparse
import json
import resource
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

import numpy as np

from app.config import settings
from app.pipeline.dedup_cluster import ONNX_INT8_MODEL_FILENAME, BgeM3Embedder

DEFAULT_MODEL_NAME = "BAAI/bge-m3"
DEFAULT_MAX_SEQ_LENGTH = 512
MIN_PARITY_COSINE_SIMILARITY = 0.985

_BENCHMARK_TEXTS: tuple[str, ...] = (
    # English Bangladesh news
    (
        "Dhaka Metro Rail resumes operations after brief glitch\n"
        "Commuter train services on MRT Line-6 between Uttara North and Motijheel resumed "
        "normal schedules on Sunday morning after engineers cleared a signalling fault near "
        "Farmgate station, Dhaka Mass Transit Company Limited officials confirmed."
    ),
    (
        "Sylhet river levels cross danger mark amid heavy monsoon rain\n"
        "Continuous downpours in upstream Meghalaya and Sylhet division pushed the Surma and "
        "Kushiyara rivers above danger marks, inundating low-lying neighbourhoods across "
        "Companiganj, Gowainghat, and Kanaighat upazilas."
    ),
    (
        "Chattogram port container handling hits monthly record\n"
        "The Chattogram Port Authority handled over 290,000 TEUs last month as garment export "
        "shipments accelerated ahead of European autumn orders and automated gate clearance "
        "reduced truck turnaround times."
    ),
    (
        "Firefighters douse Gazipur garment warehouse blaze\n"
        "Nine firefighting units brought a chemical and fabric warehouse fire in Konabari "
        "under control after three hours of effort; no casualties were reported though raw "
        "cotton bales worth several crore taka were damaged."
    ),
    (
        "Bangladesh Bank revises SME refinance credit ceiling\n"
        "The central bank issued a circular raising the working capital refinance limit for "
        "small and medium agro-processing enterprises in Rajshahi and Rangpur divisions at "
        "a subsidised four percent interest rate."
    ),
    (
        "Dengue hospitalisations rise across Dhaka South wards\n"
        "Health Directorate officials reported 412 fresh dengue admissions over the past 24 "
        "hours, prompting Dhaka South City Corporation to deploy additional larvicide teams "
        "in Jatrabari, Mugda, and Mohammadpur."
    ),
    (
        "Padma Bridge rail link adds two express commuter pairs\n"
        "Bangladesh Railway introduced two additional daily commuter trains connecting "
        "Kamalapur with Bhanga and Jashore via the Padma Bridge to ease weekend passenger rush."
    ),
    (
        "Public university admission test schedule announced\n"
        "The integrated GST university admission committee confirmed that science and humanities "
        "entrance examinations will take place across eight divisional centres next month."
    ),
    # Bangla Bangladesh news
    (
        "ঢাকা মেট্রোরেল চলাচল স্বাভাবিক হয়েছে\n"
        "কারিগরি ত্রুটি সারানোর পর উত্তরা উত্তর থেকে মতিঝিল রুটে এমআরটি লাইন-৬ এর ট্রেন "
        "চলাচল পুনরায় শুরু হয়েছে। সকালে ফার্মগেট স্টেশনের কাছে সিগন্যাল সমস্যায় সাময়িক "
        "বিলম্ব হয়েছিল বলে জানিয়েছে কর্তৃপক্ষ।"
    ),
    (
        "সিলেটে সুরমা ও কুশিয়ারা নদীর পানি বিপৎসীমার ওপরে\n"
        "টানা ভারী বর্ষণ ও উজান থেকে নেমে আসা পাহাড়ি ঢলে সিলেটের গোয়াইনঘাট, কোম্পানীগঞ্জ "
        "ও কানাইঘাট উপজেলার নিম্নাঞ্চল প্লাবিত হয়েছে। জেলা প্রশাসন আশ্রয়কেন্দ্র খুলেছে।"
    ),
    (
        "চট্টগ্রাম বন্দরে কনটেইনার হ্যান্ডলিংয়ে নতুন রেকর্ড\n"
        "তৈরি পোশাক রপ্তানি ও আমদানি পণ্য খালাস দ্রুত হওয়ায় গত মাসে চট্টগ্রাম বন্দরে "
        "কনটেইনার পরিবহন উল্লেখযোগ্য হারে বেড়েছে বলে বন্দর কর্তৃপক্ষ জানিয়েছে।"
    ),
    (
        "গাজীপুরের কোনাবাড়ীতে পোশাক কারখানার গুদামে আগুন\n"
        "ফায়ার সার্ভিসের নয়টি ইউনিটের তিন ঘণ্টার চেষ্টায় গাজীপুরের একটি পোশাক কারখানার "
        "তুলা ও কাপড়ের গুদামের আগুন নিয়ন্ত্রণে এসেছে। এতে কোনো হতাহতের ঘটনা ঘটেনি।"
    ),
    (
        "ক্ষুদ্র ও মাঝারি উদ্যোক্তাদের জন্য নতুন পুনঃঅর্থায়ন তহবিল\n"
        "রাজশাহী ও খুলনা অঞ্চলের কৃষিভিত্তিক ক্ষুদ্র ও মাঝারি শিল্প প্রতিষ্ঠানের জন্য "
        "স্বল্প সুদে ঋণ সহায়তা বাড়াতে নতুন প্রজ্ঞাপন জারি করেছে বাংলাদেশ ব্যাংক।"
    ),
    (
        "রাজধানীতে ডেঙ্গু রোগীর সংখ্যা বাড়ছে, মশক নিধন অভিযান জোরদার\n"
        "গত ২৪ ঘণ্টায় দেশের বিভিন্ন হাসপাতালে চার শতাধিক নতুন ডেঙ্গু রোগী ভর্তি হয়েছেন। "
        "স্বাস্থ্য অধিদপ্তর ও সিটি করপোরেশন এডিস মশার লার্ভা ধ্বংসে বিশেষ অভিযান চালাচ্ছে।"
    ),
    (
        "পদ্মা সেতু রেল সংযোগে নতুন কমিউটার ট্রেন চালু\n"
        "ঢাকার কমলাপুর থেকে ভাঙ্গা ও যশোর রুটে যাত্রী চাপ কমাতে বাংলাদেশ রেলওয়ে "
        "নতুন দুই জোড়া আন্তঃনগর ও কমিউটার ট্রেন চালুর সিদ্ধান্ত নিয়েছে।"
    ),
    (
        "গুচ্ছ পদ্ধতিতে বিশ্ববিদ্যালয় ভর্তি পরীক্ষার তারিখ ঘোষণা\n"
        "আগামী মাসে দেশের আটটি বিভাগীয় শহরের কেন্দ্রে একযোগে বিজ্ঞান ও মানবিক শাখার "
        "স্নাতক ভর্তি পরীক্ষা অনুষ্ঠিত হবে বলে সমন্বয় কমিটি জানিয়েছে।"
    ),
)


def _get_peak_rss_mib() -> float:
    """Return process peak resident set size in MiB (VmHWM on Linux, ru_maxrss fallback)."""
    proc_status = Path("/proc/self/status")
    if proc_status.is_file():
        for line in proc_status.read_text(encoding="utf-8").splitlines():
            if line.startswith("VmHWM:"):
                parts = line.split()
                if len(parts) >= 2 and parts[1].isdigit():
                    return int(parts[1]) / 1024.0
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def export_bge_m3_to_onnx_int8(
    *,
    output_dir: Path,
    model_name: str = DEFAULT_MODEL_NAME,
    max_seq_length: int = DEFAULT_MAX_SEQ_LENGTH,
) -> Path:
    """Export local cached BAAI/bge-m3 with CLS+L2 norm to quantized model_int8.onnx."""
    import onnx
    import torch
    from onnxruntime.quantization import QuantType, quantize_dynamic
    from transformers import AutoModel, AutoTokenizer

    class _BgeM3OnnxWrapper(torch.nn.Module):
        def __init__(self, encoder: torch.nn.Module) -> None:
            super().__init__()
            self.encoder = encoder

        def forward(
            self,
            input_ids: torch.Tensor,
            attention_mask: torch.Tensor,
        ) -> torch.Tensor:
            outputs = self.encoder(input_ids=input_ids, attention_mask=attention_mask)
            cls_embedding = outputs.last_hidden_state[:, 0, :]
            return torch.nn.functional.normalize(cls_embedding, p=2, dim=-1)

    target_dir = output_dir.expanduser()
    target_dir.mkdir(parents=True, exist_ok=True)
    int8_path = target_dir / ONNX_INT8_MODEL_FILENAME

    print(f"Loading local cached model {model_name!r} (local_files_only=True)...")
    tokenizer = AutoTokenizer.from_pretrained(model_name, local_files_only=True)
    tokenizer.model_max_length = max_seq_length
    encoder = AutoModel.from_pretrained(
        model_name,
        local_files_only=True,
        attn_implementation="eager",
    )
    wrapper = _BgeM3OnnxWrapper(encoder).eval()

    dummy_inputs = tokenizer(
        [
            "Dhaka metro rail resumes service.",
            "ঢাকায় মেট্রোরেল চলাচল শুরু হয়েছে।",
        ],
        padding=True,
        truncation=True,
        max_length=max_seq_length,
        return_tensors="pt",
    )

    prev_tempdir = tempfile.tempdir
    with tempfile.TemporaryDirectory(prefix=".tmp_export_", dir=target_dir) as tmp_dir:
        tempfile.tempdir = tmp_dir
        try:
            fp32_path = Path(tmp_dir) / "model_fp32.onnx"
            t_export = time.perf_counter()
            with torch.no_grad():
                torch.onnx.export(
                    wrapper,
                    (dummy_inputs["input_ids"], dummy_inputs["attention_mask"]),
                    str(fp32_path),
                    input_names=["input_ids", "attention_mask"],
                    output_names=["sentence_embedding"],
                    dynamic_axes={
                        "input_ids": {0: "batch_size", 1: "sequence_length"},
                        "attention_mask": {0: "batch_size", 1: "sequence_length"},
                        "sentence_embedding": {0: "batch_size"},
                    },
                    opset_version=17,
                    do_constant_folding=True,
                    dynamo=False,
                )
            export_sec = time.perf_counter() - t_export
            print(f"Exported FP32 ONNX graph in {export_sec:.2f}s.")

            fp32_proto = onnx.load(str(fp32_path), load_external_data=False)
            # Keep the final 4 encoder layers in FP32 so cosine similarity stays >= 0.99.
            nodes_to_exclude = [
                node.name
                for node in fp32_proto.graph.node
                if node.op_type == "MatMul"
                and any(f"layer.{idx}/" in node.name for idx in (20, 21, 22, 23))
            ]

            t_quant = time.perf_counter()
            quantize_dynamic(
                str(fp32_path),
                str(int8_path),
                op_types_to_quantize=["MatMul"],
                per_channel=True,
                weight_type=QuantType.QInt8,
                nodes_to_exclude=nodes_to_exclude,
            )
            quant_sec = time.perf_counter() - t_quant
            size_mb = int8_path.stat().st_size / (1024 * 1024)
            print(
                f"Quantized INT8 model saved to {int8_path} "
                f"({size_mb:.1f} MiB) in {quant_sec:.2f}s."
            )
        finally:
            tempfile.tempdir = prev_tempdir

    tokenizer.save_pretrained(str(target_dir))
    print(f"Saved tokenizer files alongside model in {target_dir}.")
    return int8_path


def _run_bench_worker(
    *,
    backend: str,
    onnx_dir: Path,
    model_name: str,
    max_seq_length: int,
    out_path: Path,
    repeats: int = 3,
) -> None:
    """Measure load time, encode throughput, peak RSS, and vectors in a clean process."""
    texts = list(_BENCHMARK_TEXTS)
    embedder = BgeM3Embedder(
        model_name=model_name,
        max_seq_length=max_seq_length,
        device="cpu",
        backend=backend,
        onnx_dir=onnx_dir,
    )

    t_load_start = time.perf_counter()
    embedder._ensure_model()
    load_sec = time.perf_counter() - t_load_start

    # Warmup pass so one-time runtime/cache allocation is excluded from throughput.
    _ = embedder.encode(texts[:2])

    t_encode_start = time.perf_counter()
    last_vecs: list[list[float]] = []
    for _ in range(repeats):
        last_vecs = embedder.encode(texts)
    encode_sec = time.perf_counter() - t_encode_start

    total_sentences = len(texts) * repeats
    peak_rss_mib = _get_peak_rss_mib()
    arr = np.asarray(last_vecs, dtype=np.float32)

    np.savez(
        out_path,
        embeddings=arr,
        meta=np.asarray(
            [
                json.dumps(
                    {
                        "backend": embedder.active_backend,
                        "load_sec": load_sec,
                        "encode_sec": encode_sec,
                        "total_sentences": total_sentences,
                        "sentences_per_sec": total_sentences / max(encode_sec, 1e-9),
                        "ms_per_sentence": (encode_sec * 1000.0) / total_sentences,
                        "peak_rss_mib": peak_rss_mib,
                    }
                )
            ]
        ),
    )


def run_benchmark(
    *,
    onnx_dir: Path,
    model_name: str = DEFAULT_MODEL_NAME,
    max_seq_length: int = DEFAULT_MAX_SEQ_LENGTH,
    repeats: int = 3,
) -> dict[str, Any]:
    """Compare PyTorch CPU vs ONNX-int8 in isolated child processes for true peak RSS."""
    target_dir = onnx_dir.expanduser()
    int8_path = target_dir / ONNX_INT8_MODEL_FILENAME
    if not int8_path.is_file():
        raise FileNotFoundError(
            f"Cannot benchmark: {int8_path} not found. Run without --benchmark-only first."
        )

    results: dict[str, dict[str, Any]] = {}
    embeddings: dict[str, np.ndarray] = {}

    with tempfile.TemporaryDirectory(prefix="bge_m3_bench_") as tmp_dir:
        for backend in ("pytorch", "onnx_int8"):
            out_npz = Path(tmp_dir) / f"{backend}.npz"
            cmd = [
                sys.executable,
                "-m",
                "app.scripts.export_bge_m3_onnx",
                "--_bench-worker",
                backend,
                "--_bench-out",
                str(out_npz),
                "--output-dir",
                str(target_dir),
                "--model-name",
                model_name,
                "--max-seq-length",
                str(max_seq_length),
                "--repeats",
                str(repeats),
            ]
            subprocess.run(cmd, check=True)
            with np.load(out_npz, allow_pickle=False) as data:
                embeddings[backend] = np.asarray(data["embeddings"], dtype=np.float32)
                results[backend] = json.loads(str(data["meta"][0]))

    pt_vecs = embeddings["pytorch"]
    ort_vecs = embeddings["onnx_int8"]
    cos_sims = np.sum(pt_vecs * ort_vecs, axis=-1)
    mean_cos = float(np.mean(cos_sims))
    min_cos = float(np.min(cos_sims))

    pt = results["pytorch"]
    ort = results["onnx_int8"]
    speedup = ort["sentences_per_sec"] / max(pt["sentences_per_sec"], 1e-9)
    rss_delta_mib = ort["peak_rss_mib"] - pt["peak_rss_mib"]

    summary = {
        "pytorch": pt,
        "onnx_int8": ort,
        "speedup": speedup,
        "rss_delta_mib": rss_delta_mib,
        "mean_cosine_similarity": mean_cos,
        "min_cosine_similarity": min_cos,
        "num_sentences": len(_BENCHMARK_TEXTS),
    }

    print("\n=== BGE-M3 CPU Benchmark: PyTorch vs ONNX-INT8 ===")
    print(
        f"PyTorch CPU : {pt['sentences_per_sec']:.2f} sent/s "
        f"({pt['ms_per_sentence']:.1f} ms/sent), "
        f"load={pt['load_sec']:.2f}s, peak_rss={pt['peak_rss_mib']:.1f} MiB"
    )
    print(
        f"ONNX-INT8   : {ort['sentences_per_sec']:.2f} sent/s "
        f"({ort['ms_per_sentence']:.1f} ms/sent), "
        f"load={ort['load_sec']:.2f}s, peak_rss={ort['peak_rss_mib']:.1f} MiB"
    )
    print(
        f"Comparison  : speedup={speedup:.2f}x, "
        f"rss_diff={rss_delta_mib:+.1f} MiB, "
        f"mean_cosine_sim={mean_cos:.6f}, min_cosine_sim={min_cos:.6f}"
    )

    if mean_cos < MIN_PARITY_COSINE_SIMILARITY:
        raise RuntimeError(
            f"Mean cosine similarity {mean_cos:.6f} is below required "
            f"{MIN_PARITY_COSINE_SIMILARITY:.3f}"
        )
    return summary


def build_arg_parser() -> argparse.ArgumentParser:
    """Build CLI parser for export and benchmark flags."""
    parser = argparse.ArgumentParser(
        description="Export local BAAI/bge-m3 to INT8 ONNX and optionally benchmark vs PyTorch CPU."
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=settings.EMBEDDER_ONNX_DIR,
        help="Target directory for model_int8.onnx and tokenizer files.",
    )
    parser.add_argument(
        "--model-name",
        default=DEFAULT_MODEL_NAME,
        help="Local HuggingFace / SentenceTransformer model ID.",
    )
    parser.add_argument(
        "--max-seq-length",
        type=int,
        default=DEFAULT_MAX_SEQ_LENGTH,
        help="Maximum sequence length matching BgeM3Embedder.",
    )
    parser.add_argument(
        "--benchmark",
        action="store_true",
        help="Run PyTorch CPU vs ONNX-INT8 throughput, peak RSS, and cosine similarity benchmark.",
    )
    parser.add_argument(
        "--benchmark-only",
        action="store_true",
        help="Skip ONNX export and only run the benchmark against existing model_int8.onnx.",
    )
    parser.add_argument(
        "--repeats",
        type=int,
        default=3,
        help="Number of benchmark passes over the bilingual corpus.",
    )
    parser.add_argument(
        "--_bench-worker",
        choices=["pytorch", "onnx_int8"],
        default=None,
        help=argparse.SUPPRESS,
    )
    parser.add_argument(
        "--_bench-out",
        type=Path,
        default=None,
        help=argparse.SUPPRESS,
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for ONNX INT8 export and benchmarking."""
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    if args._bench_worker is not None:
        if args._bench_out is None:
            parser.error("--_bench-out is required with --_bench-worker")
        _run_bench_worker(
            backend=args._bench_worker,
            onnx_dir=args.output_dir,
            model_name=args.model_name,
            max_seq_length=args.max_seq_length,
            out_path=args._bench_out,
            repeats=max(1, args.repeats),
        )
        return 0

    if not args.benchmark_only:
        export_bge_m3_to_onnx_int8(
            output_dir=args.output_dir,
            model_name=args.model_name,
            max_seq_length=args.max_seq_length,
        )

    if args.benchmark or args.benchmark_only:
        run_benchmark(
            onnx_dir=args.output_dir,
            model_name=args.model_name,
            max_seq_length=args.max_seq_length,
            repeats=max(1, args.repeats),
        )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
