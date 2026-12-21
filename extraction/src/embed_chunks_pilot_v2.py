#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""PolyLitKG pilot: inspect existing chunks, then generate real dense embeddings.
Revised model download and offline loading. --embed: separate immutable artifact.
No Neo4j changes, no LLM extraction calls. No silently truncated chunks.
"""
from __future__ import annotations
import argparse
import hashlib
import json
import math
import os
import sys
import time
from pathlib import Path
from datetime import datetime, timezone
from collections import Counter

MODEL = "BAAI/bge-m3"
# Official Hugging Face revision and SHA256 of the published PyTorch weights.
MODEL_REVISION = "5617a9f61b028005a4858fdac845db406aefb181"
WEIGHTS_SHA256 = "b5e0ce3470abf5ef3831aa1bd5553b486803e83251590ab7ff35a117cf6aad38"
MODEL_FILES = (
    "pytorch_model.bin", "config.json", "config_sentence_transformers.json",
    "modules.json", "sentence_bert_config.json", "sentencepiece.bpe.model",
    "special_tokens_map.json", "tokenizer.json", "tokenizer_config.json",
    "1_Pooling/config.json",
)
DATASET = "pilot_v1_bd8e695fe167053f"
PAPERS = {f"polymer_fluorinated_{i:03d}" for i in
          (2,12,22,99,119,122,127,132,144,151,204,248,267,313,314)}

def sha(data):
    return hashlib.sha256(data).hexdigest()

def canonical(x):
    return json.dumps(x, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":"), allow_nan=False)

def require(ok, message):
    if not ok:
        raise ValueError(message)

def inspect(root):
    graph_path = root / "outputs/fusion_pilot_v1/corpus_graph.json"
    graph = json.loads(graph_path.read_text(encoding="utf-8-sig"))
    docs = graph["documents"]
    papers = {d["paper_id"] for d in docs}
    require(papers == PAPERS and len(docs) == 15,
            "Fusion graph does not match the expected 15-paper pilot.")
    audit = json.loads((graph_path.parent / "fusion_audit.json").read_text(
        encoding="utf-8-sig"))
    graph_hash = sha(canonical(graph).encode("utf-8"))
    require(graph_hash == audit["corpus_sha256"], "Corpus hash mismatch.")
    mapping = json.loads((graph_path.parent / "fusion_mapping.json").read_text(
        encoding="utf-8-sig"))
    registry = json.loads((graph_path.parent / "controlled_vocabularies.json").read_text(
        encoding="utf-8-sig"))
    map_hash = sha(canonical(mapping).encode("utf-8"))
    registry_hash = sha(canonical(registry).encode("utf-8"))
    require(map_hash == audit["provenance_sha256"], "Mapping hash mismatch.")
    require(registry_hash == audit["registry_sha256"], "Registry hash mismatch.")
    ds = "pilot_v1_" + sha(canonical({"graph": graph_hash, "map": map_hash,
                 "registry": registry_hash}).encode("utf-8"))[:16]
    require(ds == DATASET, f"Unexpected dataset ID: {ds}")
    require(all(audit["checks"].values()), "Fusion audit failed.")
    records, files, problems = [], [], []
    print("DATASET:", ds)
    for pid in sorted(papers):
        path = root / "outputs/prepared_general" / pid / "chunks.jsonl"
        if not path.is_file():
            problems.append(f"Missing: {path}")
            continue
        blob = path.read_bytes()
        ids, sizes, keys = set(), [], set()
        for line_no, line in enumerate(blob.decode("utf-8-sig").splitlines(), 1):
            if not line.strip():
                continue
            try:
                raw = json.loads(line)
                require(isinstance(raw, dict), "Expected JSON object")
                keys.update(raw)
                cid, text = raw.get("chunk_id"), raw.get("text")
                require(isinstance(cid, str) and bool(cid.strip()),
                        f"No valid chunk_id; keys={sorted(raw)}")
                require(isinstance(text, str) and bool(text.strip()),
                        f"No nonempty text; keys={sorted(raw)}")
                require(cid not in ids, f"Duplicate chunk_id {cid}")
                for field in ("paper_id", "doc_id", "document_id"):
                    if field in raw and raw[field] is not None:
                        require(raw[field] == pid, f"{field} mismatch: {raw[field]!r}")
                ids.add(cid)
                sizes.append(len(text))
                records.append({
                    "paper_id": pid, "chunk_id": cid, "chunk_order": len(sizes)-1,
                    "text": text, "text_sha256": sha(text.encode("utf-8")),
                    "source_file": path.relative_to(root).as_posix(),
                    "source_file_sha256": sha(blob), "source_line": line_no,
                    "source_metadata": {k:v for k,v in raw.items() if k != "text"},
                })
            except Exception as exc:
                problems.append(f"{pid}:{line_no}: {exc}")
        if not sizes:
            problems.append(f"No valid chunks: {pid}")
        files.append({"paper_id": pid, "file": path.relative_to(root).as_posix(),
                      "sha256": sha(blob), "count": len(sizes),
                      "max_chars": max(sizes, default=0), "fields": sorted(keys)})
        print(f"{pid}: chunks={len(sizes)}, max_chars={max(sizes, default=0)}, "
              f"fields={','.join(sorted(keys))}")
    if problems:
        raise ValueError("Chunk inspection failed:\n" + "\n".join(problems))
    require(len(files) == 15 and records, "Incomplete input.")
    print(f"INPUT PREFLIGHT PASS: papers={len(files)}, chunks={len(records)}")
    return records, files, graph_hash

def embed(args, records, files, graph_hash, root):
    import importlib.metadata
    import numpy as np
    import torch
    from huggingface_hub import snapshot_download
    from sentence_transformers import SentenceTransformer

    out = root / "outputs/chunk_embedding_pilot_v1"
    require(not out.exists(), f"Output exists: {out}. Preserve it; do not overwrite.")
    device = args.device or ("cuda" if torch.cuda.is_available() else "cpu")
    print("DEVICE:", device, flush=True)
    # Download only the files required for dense SentenceTransformer inference.
    # A local directory is supported for restricted-network environments.
    if args.model_dir is not None:
        local = args.model_dir.resolve()
        model_source = "local_directory"
    else:
        local = Path(snapshot_download(
            repo_id=MODEL, revision=args.revision, token=False,
            allow_patterns=list(MODEL_FILES) + ["2_Normalize/*"],
            max_workers=2, local_files_only=args.local_files_only,
        ))
        model_source = os.environ.get("HF_ENDPOINT", "https://huggingface.co")
    print("MODEL PATH:", local, flush=True)
    require(local.is_dir(), f"Missing model directory: {local}")
    missing = [name for name in MODEL_FILES if not (local / name).is_file()]
    require(not missing, f"Model snapshot incomplete: {missing}")
    # Hash in bounded memory; verify the binary BEFORE loading it.
    model_hashes = {}
    for name in MODEL_FILES:
        h = hashlib.sha256()
        with (local / name).open("rb") as f:
            for piece in iter(lambda: f.read(8 * 1024 * 1024), b""):
                h.update(piece)
        model_hashes[name] = h.hexdigest()
    require(model_hashes["pytorch_model.bin"] == WEIGHTS_SHA256,
            "Weight SHA256 differs from the verified official BAAI release; "
            "do not load this file.")
    modules = json.loads((local / "modules.json").read_text(encoding="utf-8-sig"))
    require([(m["type"], m["path"]) for m in modules] == [
        ("sentence_transformers.models.Transformer", ""),
        ("sentence_transformers.models.Pooling", "1_Pooling"),
        ("sentence_transformers.models.Normalize", "2_Normalize"),
    ], "Unexpected SentenceTransformer module configuration.")
    revision = (Path(local).name if args.model_dir is None else
                "local_sha256_" + sha(canonical(model_hashes).encode("utf-8")))
    print("MODEL:", MODEL, "REVISION:", revision, flush=True)
    print("MODEL WEIGHTS SHA256 VERIFIED", flush=True)
    model = SentenceTransformer(
        str(local), device=device, trust_remote_code=False,
        local_files_only=True, model_kwargs={"use_safetensors": False},
    )
    limit = min(8192, int(model.max_seq_length))
    dimension = int(model.get_sentence_embedding_dimension())
    require(dimension == 1024, f"Unexpected model dimension {dimension}")
    # Inspect actual token count (including special tokens) before model.encode.
    for i, r in enumerate(records):
        n = len(model.tokenizer(r["text"], add_special_tokens=True,
                                truncation=False, verbose=False)["input_ids"])
        require(0 < n <= limit, f"Chunk {r['chunk_id']} has {n} tokens; "
                f"limit={limit}. No truncation. Re-splitting is required.")
        r["token_count"] = n
    print("TOKEN PREFLIGHT PASS:", "max_tokens=",
          max(r["token_count"] for r in records), "model_limit=", limit, flush=True)
    start = time.perf_counter()
    out.parent.mkdir(parents=True, exist_ok=True)
    stage = out.with_name(out.name + ".incomplete")
    require(not stage.exists(), f"Staging directory exists: {stage}")
    stage.mkdir()
    path = stage / "chunk_embeddings.jsonl"
    with path.open("w", encoding="utf-8", newline="\n") as f:
        for offset in range(0, len(records), args.batch_size):
            batch = records[offset:offset+args.batch_size]
            vectors = np.asarray(model.encode([r["text"] for r in batch],
                batch_size=args.batch_size, normalize_embeddings=True,
                convert_to_numpy=True, show_progress_bar=False))
            require(vectors.shape == (len(batch), dimension), "Wrong vector shape.")
            require(np.isfinite(vectors).all(), "Non-finite vector.")
            require(np.allclose(np.linalg.norm(vectors, axis=1), 1, atol=1e-4),
                    "Invalid vector norm.")
            for r, v in zip(batch, vectors):
                row = dict(r, parent_dataset_id=DATASET,
                           embedding_model_name=MODEL, embedding_model_revision=revision,
                           embedding_dimension=dimension, embedding=v.astype(float).tolist())
                f.write(canonical(row) + "\n")
            print(f"EMBEDDED {offset+len(batch)}/{len(records)}", flush=True)
    # Re-read output and verify source hashes, coverage and all vector values.
    seen = set()
    expected = {(r["paper_id"], r["chunk_id"]): r for r in records}
    with path.open(encoding="utf-8") as f:
        for line in f:
            r = json.loads(line)
            key = (r["paper_id"], r["chunk_id"])
            require(key in expected and key not in seen, "Output ID mismatch.")
            for field, value in expected[key].items():
                require(r[field] == value, f"Output field mismatch: {field}")
            v = r["embedding"]
            require(len(v) == dimension and all(math.isfinite(x) for x in v)
                    and abs(math.sqrt(sum(x*x for x in v))-1) < 1e-4,
                    "Output vector verification failed.")
            seen.add(key)
    require(seen == set(expected), "Output chunk coverage mismatch.")
    versions = {x: importlib.metadata.version(x) for x in
                ("sentence-transformers", "transformers", "torch", "huggingface-hub", "numpy")}
    report = {
        "status": "embedded_verified", "parent_dataset_id": DATASET,
        "corpus_sha256": graph_hash, "papers": len(files), "chunks": len(records),
        "model": MODEL, "revision": revision, "dimension": dimension,
        "model_source": model_source, "model_files_sha256": model_hashes,
        "device": device, "max_seq_length": limit,
        "max_observed_tokens": max(r["token_count"] for r in records),
        "truncated_chunks": 0, "normalized": True,
        "file_sha256": sha(path.read_bytes()), "inputs": files,
        "package_versions": versions,
        "encoding_seconds": round(time.perf_counter()-start, 3),
        "created_utc": datetime.now(timezone.utc).isoformat(),
        "neo4j_imported": False,
    }
    (stage / "embedding_audit.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    require(not out.exists(), "Output appeared during execution.")
    stage.rename(out)
    print("EMBEDDING VERIFIED:", canonical({k:v for k,v in report.items() if k != "inputs"}))
    print("OUTPUT:", out)

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--embed", action="store_true")
    parser.add_argument("--device", choices=("cpu", "cuda"))
    parser.add_argument("--batch-size", type=int, default=4)
    parser.add_argument("--revision", default=MODEL_REVISION,
                        help="Pinned Hugging Face revision; weights are verified.")
    parser.add_argument("--model-dir", type=Path,
                        help="Use an already downloaded local BGE-M3 directory.")
    parser.add_argument("--local-files-only", action="store_true",
                        help="Use Hugging Face cache without network access.")
    args = parser.parse_args()
    require(args.batch_size > 0, "Batch size must be positive.")
    root = args.root.resolve()
    records, files, graph_hash = inspect(root)
    if args.embed:
        embed(args, records, files, graph_hash, root)
    else:
        print("INSPECT ONLY: no model download, no embedding, no Neo4j changes.")

if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print("ERROR:", type(exc).__name__, str(exc), file=sys.stderr)
        sys.exit(1)
