#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
PolyLitKG Review — local, offline, read-only graph + Markdown QA viewer.

Place polylitkg_review.py and polylitkg_review.html in the PolyLitKG-E2E
project root. Run: python polylitkg_review.py

No third-party Python packages are required. JSON graph/review and Markdown
are READ-ONLY. Only annotations in outputs/review_annotations/ are written.
The server listens on 127.0.0.1, not the public network.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import sys
import threading
import urllib.parse
import webbrowser

MAX_BODY = 128 * 1024
MAX_FILE = 35 * 1024 * 1024
SKIP_DIRS = {".git", ".venv", "venv", "node_modules", "__pycache__", "images",
             ".pytest_cache", "site-packages", "dist", "build", ".idea", ".vscode"}
ALLOWED_TYPES = {"node", "edge", "issue"}
ALLOWED_STATES = {"unreviewed", "correct", "incorrect", "uncertain",
                  "pending", "resolved", "needs_review"}


def load_json(path: Path):
    if not path or not path.is_file():
        return None
    if path.stat().st_size > MAX_FILE:
        raise ValueError(f"JSON file too large: {path.name}")
    return json.loads(path.read_text(encoding="utf-8-sig"))


def read_jsonl(path: Path):
    if not path or not path.is_file():
        return []
    if path.stat().st_size > MAX_FILE:
        raise ValueError("Position index too large")
    return [json.loads(line) for line in path.read_text(
        encoding="utf-8-sig").splitlines() if line.strip()]


def walk_graphs(root: Path):
    """Search project outputs and common offline demo locations, not .venv."""
    # Walk the project root, but prune bulky irrelevant subtrees.
    for folder, subdirs, files in os.walk(root):
        subdirs[:] = [x for x in subdirs if x not in SKIP_DIRS
                      and not x.startswith(".")]
        folder_path = Path(folder)
        relative = folder_path.relative_to(root)
        if len(relative.parts) > 8:
            subdirs[:] = []
            continue
        if "paper_kg.json" in files:
            yield folder_path / "paper_kg.json"
        if not relative.parts:
            for name in files:
                if re.fullmatch(
                        r"PolyLitKG_\d+_paper_kg_离线模拟\.json", name):
                    yield folder_path / name


def review_path_for(graph_path: Path):
    # Review V2 takes precedence without overwriting the original Review.
    # The only permitted V2 name is in the same directory as paper_kg.json.
    if graph_path.name == "paper_kg.json":
        v2 = graph_path.with_name("paper_kg_review_v2.json")
        return v2 if v2.is_file() else graph_path.with_name("paper_kg_review.json")
    if "paper_kg_离线模拟.json" in graph_path.name:
        return graph_path.with_name(
            graph_path.name.replace("paper_kg_", "paper_kg_review_"))
    return graph_path.with_name("paper_kg_review.json")


def scan_catalog(root: Path):
    catalog = {}
    for path in walk_graphs(root):
        try:
            obj = load_json(path)
            if not isinstance(obj, dict):
                continue
            doc = obj.get("document") or {}
            nodes = obj.get("nodes")
            edges = obj.get("edges")
            if not isinstance(doc, dict) or not isinstance(nodes, list) \
                    or not isinstance(edges, list):
                continue
            paper_id = str(doc.get("paper_id") or path.parent.name)
            key = hashlib.sha256(
                path.relative_to(root).as_posix().encode()).hexdigest()[:18]
            part = str(path.relative_to(root))
            mode = ("模拟/示例" if "simulated" in part.lower()
                    or "offline" in part.lower()
                    or "模拟" in part or "example" in part.lower()
                    else "正式候选")
            review_path = review_path_for(path)
            if review_path.is_file():
                report = load_json(review_path)
                if isinstance(report, dict) and report.get("simulation"):
                    mode = "模拟/示例"
            catalog[key] = {
                "key": key, "paper_id": paper_id,
                "title": str(doc.get("title") or paper_id),
                "mode": mode,
                "graph_path": path,
                "review_path": review_path if review_path.is_file() else None,
                "relative_path": part,
                "node_count": len(nodes), "edge_count": len(edges),
            }
        except (OSError, ValueError, UnicodeError, json.JSONDecodeError):
            continue
    # Production candidate first, then sorted paper numbers.
    return dict(sorted(catalog.items(), key=lambda pair: (
        re.search(r"\d+", pair[1]["paper_id"]).group()
        if re.search(r"\d+", pair[1]["paper_id"]) else pair[1]["paper_id"],
        pair[1]["mode"] != "正式候选", pair[1]["relative_path"]
    )))


def safe_filename(name):
    return bool(name and Path(name).name == name and name not in {".", ".."})


def find_markdown(root: Path, entry, graph):
    docid = entry["paper_id"]
    md_candidates = []
    for source in graph.get("sources", []) or []:
        if not isinstance(source, dict):
            continue
        if source.get("source_type") in ("markdown", "md", None):
            basename = source.get("path") or source.get("file")
            if basename and safe_filename(str(basename)) and str(basename).endswith(".md"):
                md_candidates.append(str(basename))
    match = re.search(r"(\d{3})$", docid)
    if match:
        md_candidates += [f"fluorinatedpolymer_{match.group(1)}_1.md"]
    md_candidates = list(dict.fromkeys(md_candidates))
    roots = [
        root / "input" / "processed" / docid,
        root,
        entry["graph_path"].parent,
        entry["graph_path"].parent.parent,
    ]
    # Demo archives may be extracted into an extra nesting level.
    for candidate_parent in (root / "offline_demo_bundle",
                             root / "offline_mock_267"):
        roots += [candidate_parent / "input" / "processed" / docid,
                  candidate_parent]
    for parent in roots:
        for filename in md_candidates:
            p = parent / filename
            if p.is_file() and p.stat().st_size <= MAX_FILE:
                return p
    # A limited fallback only in processed sources, not arbitrary disk search.
    if md_candidates:
        processed = root / "input" / "processed"
        if processed.is_dir():
            for sub in processed.iterdir():
                if sub.is_dir() and sub.name == docid:
                    files = sorted(sub.glob("*_1.md"))
                    if len(files) == 1 and files[0].stat().st_size <= MAX_FILE:
                        return files[0]
    return None


def find_position_index(root: Path, entry):
    docid = entry["paper_id"]
    paths = [
        root / "outputs" / "positioned_general" / docid / "paragraphs.jsonl",
        root / "outputs" / "positioned" / docid / "paragraphs.jsonl",
        root / "offline_demo_bundle" / "offline_mock_267" / "outputs" /
        "positioned_general" / docid / "paragraphs.jsonl",
    ]
    for path in paths:
        if path.is_file():
            return path
    return None


def annotations_path(root: Path, entry):
    safe_id = re.sub(r"[^A-Za-z0-9_-]", "_", entry["paper_id"])
    return root / "outputs" / "review_annotations" / (
        f"{safe_id}_{entry['key']}.json")


def read_annotations(root: Path, entry):
    path = annotations_path(root, entry)
    if path.is_file():
        result = load_json(path)
        if isinstance(result, dict) and isinstance(result.get("items"), dict):
            return result
    return {"paper_id": entry["paper_id"],
            "graph_path": entry["relative_path"], "items": {}}


def write_annotation(root: Path, entry, item_type, item_id, status, note):
    if item_type not in ALLOWED_TYPES or status not in ALLOWED_STATES:
        raise ValueError("Invalid annotation type/status")
    if not isinstance(item_id, str) or not 1 <= len(item_id) <= 180:
        raise ValueError("Invalid annotation ID")
    if not isinstance(note, str) or len(note) > 6000:
        raise ValueError("Invalid annotation note")
    graph = load_json(entry["graph_path"])
    if item_type == "node":
        ids = {str(n.get("index")) for n in graph.get("nodes", [])
               if n.get("type") != "原文证据"}
    elif item_type == "edge":
        evidence_ids = {
            str(n.get("index")) for n in graph.get("nodes", [])
            if n.get("type") == "原文证据"
        }
        ids = {
            f"e{i+1:04d}"
            for i, edge in enumerate(graph.get("edges", []))
            if edge.get("type") != "支持"
            and str(edge.get("from_index")) not in evidence_ids
            and str(edge.get("to_index")) not in evidence_ids
        }
    else:
        review = load_json(entry["review_path"]) if entry["review_path"] else {}
        ids = {str(issue.get("issue_id") or f"issue-{i+1}")
               for i, issue in enumerate((review or {}).get("issues") or [])}
    if item_id not in ids:
        raise ValueError("Annotation target not found in selected paper")

    data = read_annotations(root, entry)
    data["items"][f"{item_type}:{item_id}"] = {
        "status": status, "note": note,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    path = annotations_path(root, entry)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n",
                   encoding="utf-8")
    tmp.replace(path)
    return data


def build_payload(root: Path, entry):
    graph = load_json(entry["graph_path"])
    review = load_json(entry["review_path"]) if entry["review_path"] else {}
    md_path = find_markdown(root, entry, graph)
    md = md_path.read_text(encoding="utf-8-sig") if md_path else None
    pos_path = find_position_index(root, entry)
    positions = read_jsonl(pos_path) if pos_path else []
    positions = [
        {
            "paragraph_id": r.get("paragraph_id"),
            "start_line": r.get("start_line"),
            "end_line": r.get("end_line"),
            "start_char": r.get("start_char"),
            "end_char": r.get("end_char"),
            "section": r.get("section"),
        }
        for r in positions if isinstance(r, dict)
    ]

    expected_sha = None
    for s in graph.get("sources", []) or []:
        if isinstance(s, dict) and s.get("source_type") == "markdown":
            expected_sha = s.get("sha256")
            break
    if not expected_sha:
        expected_sha = (review or {}).get("source_md_sha256")
    actual_sha = hashlib.sha256(md_path.read_bytes()).hexdigest() if md_path else None
    source_sha_match = (
        expected_sha == actual_sha if expected_sha and actual_sha else None)
    warnings = []
    if md is None:
        warnings.append("找不到该论文的 Markdown，右侧请手动选择对应的 .md 文件。")
    if source_sha_match is False:
        warnings.append("原文 Markdown SHA-256 与档案记录不一致，行号/摘录定位可能失准。")
    if not entry["review_path"]:
        warnings.append("未找到 paper_kg_review.json；无法显示预存冲突报告。")
    if not positions:
        warnings.append("未发现 paragraphs.jsonl；将使用 Evidence 节点的原文行号定位。")
    return {
        "paper": {
            "key": entry["key"], "paper_id": entry["paper_id"],
            "title": entry["title"], "mode": entry["mode"],
            "graph_path": entry["relative_path"],
            "markdown_path": str(md_path.relative_to(root)) if md_path else None,
            "position_path": str(pos_path.relative_to(root)) if pos_path else None,
            "source_sha_match": source_sha_match,
        },
        "graph": graph, "review": review or {},
        "markdown": md, "paragraphs": positions,
        "annotations": read_annotations(root, entry), "warnings": warnings,
    }


def create_handler(root: Path, html_path: Path):
    class Handler(BaseHTTPRequestHandler):
        server_version = "PolyLitKGReview/1.0"

        def log_message(self, format, *args):
            # Concise, no requests bodies / project content in logs.
            sys.stderr.write("[PolyLitKG] " + format % args + "\n")

        def reply(self, status, content, ctype="application/json; charset=utf-8",
                  filename=None):
            if not isinstance(content, bytes):
                if isinstance(content, str):
                    content = content.encode("utf-8")
                else:
                    content = json.dumps(content, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(content)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("Content-Security-Policy",
                             "default-src 'self' 'unsafe-inline' data:; "
                             "connect-src 'self'; object-src 'none'; base-uri 'none'")
            if filename:
                self.send_header("Content-Disposition",
                                 f'attachment; filename="{filename}"')
            self.end_headers()
            self.wfile.write(content)

        def do_GET(self):
            route = urllib.parse.urlparse(self.path)
            args = urllib.parse.parse_qs(route.query)
            catalog = scan_catalog(root)
            try:
                if route.path in ("/", "/index.html"):
                    return self.reply(200, html_path.read_bytes(),
                                      "text/html; charset=utf-8")
                if route.path == "/api/health":
                    return self.reply(200, {"ok": True})
                if route.path == "/api/papers":
                    items = [{
                        k: value for k, value in entry.items()
                        if k not in ("graph_path", "review_path")
                    } for entry in catalog.values()]
                    return self.reply(200, {"papers": items, "root": str(root)})
                key = args.get("key", [""])[0]
                if route.path in ("/api/paper", "/api/annotations",
                                  "/api/export-annotations"):
                    if key not in catalog:
                        return self.reply(404, {"error": "Unknown paper key"})
                    entry = catalog[key]
                    if route.path == "/api/paper":
                        return self.reply(200, build_payload(root, entry))
                    annotations = read_annotations(root, entry)
                    if route.path == "/api/export-annotations":
                        return self.reply(200, annotations, filename=(
                            entry["paper_id"] + "_manual_review.json"))
                    return self.reply(200, annotations)
                return self.reply(404, {"error": "Unknown endpoint"})
            except (OSError, ValueError, UnicodeError, json.JSONDecodeError) as exc:
                return self.reply(422, {"error": str(exc)})

        def do_POST(self):
            route = urllib.parse.urlparse(self.path)
            if route.path != "/api/annotation":
                return self.reply(404, {"error": "Unknown endpoint"})
            # A foreign page cannot set the required custom header without CORS.
            if self.headers.get("X-PolyLitKG-Review") != "local-review-v1":
                return self.reply(403, {"error": "Missing local-review header"})
            origin = self.headers.get("Origin")
            allowed = f"http://127.0.0.1:{self.server.server_port}"
            if origin and origin != allowed:
                return self.reply(403, {"error": "Origin rejected"})
            if not self.headers.get("Content-Type", "").startswith(
                    "application/json"):
                return self.reply(415, {"error": "Expect application/json"})
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > MAX_BODY:
                    return self.reply(413, {"error": "Invalid body size"})
                body = json.loads(self.rfile.read(length).decode("utf-8"))
                catalog = scan_catalog(root)
                entry = catalog.get(body.get("key"))
                if entry is None:
                    return self.reply(404, {"error": "Unknown paper key"})
                result = write_annotation(
                    root, entry, body.get("item_type"),
                    body.get("item_id"), body.get("status"),
                    body.get("note", ""))
                return self.reply(200, result)
            except (ValueError, OSError, UnicodeError, json.JSONDecodeError) as exc:
                return self.reply(422, {"error": str(exc)})
    return Handler


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", default=None,
                        help="PolyLitKG project root; defaults to program folder")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--no-browser", action="store_true")
    parser.add_argument("--check", action="store_true",
                        help="List discovered archives and exit")
    args = parser.parse_args()
    if args.root:
        root = Path(args.root).expanduser().resolve()
    else:
        root = Path(sys.executable if getattr(sys, "frozen", False)
                    else __file__).resolve().parent
    if not root.is_dir():
        parser.error(f"Invalid project root: {root}")
    assets = Path(getattr(sys, "_MEIPASS", Path(__file__).resolve().parent))
    html_path = assets / "polylitkg_review.html"
    if not html_path.is_file():
        raise SystemExit("Missing polylitkg_review.html. Put it beside this script.")
    catalog = scan_catalog(root)
    print(f"Project root: {root}")
    print(f"Found {len(catalog)} paper archive(s)")
    for entry in catalog.values():
        print(f"  {entry['paper_id']:26} {entry['mode']:10} {entry['relative_path']}")
    if args.check:
        return
    server = ThreadingHTTPServer(
        ("127.0.0.1", args.port), create_handler(root, html_path))
    url = f"http://127.0.0.1:{server.server_port}/"
    print("Open in browser:", url)
    print("Press Ctrl+C to stop. Source files are read-only.")
    if not args.no_browser:
        threading.Timer(0.4, lambda: webbrowser.open(url)).start()
    try:
        server.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        print("\nStopped.")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
