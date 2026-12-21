#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""PolyLitKG general paragraph index built from the *same* source blocks as
prepare_processed_paper_general.py.

Source of truth: outputs/prepared_general/<document_id>/blocks.jsonl.
The script never reclassifies headings or re-segments text. Original Markdown
is used solely for SHA-256 and exact-source-span verification.

Examples (from project root):
  python src/build_paragraph_index_general.py --paper 267 --dry-run
  python src/build_paragraph_index_general.py --paper 267

Output: outputs/positioned_general/<document_id>/
        paragraphs.jsonl, position_audit.json

Old outputs/prepared and outputs/positioned are never overwritten.
If an old paragraph index exists, ID+offset compatibility is checked and
a mismatch stops execution before any output is written.
"""
from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path


VALID_TYPES = {
    "front_matter", "excluded", "abstract", "introduction",
    "methods", "results", "conclusion", "other",
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def read_jsonl(path):
    return [
        json.loads(line)
        for line in path.read_text(encoding="utf-8-sig").splitlines()
        if line.strip()
    ]


def jsonl(rows):
    return "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows)


def build_position_records(source, source_sha, manifest, sections, blocks):
    """Build paragraph records in memory; no file or database writes."""
    doc = manifest["document_id"]
    md_name = manifest["source_md"]
    require(bool(doc and md_name), "Empty document_id / source_md")
    require(manifest.get("md_sha256") == source_sha,
            "Markdown SHA-256 does not match prepared_general manifest")
    require(Path(md_name).name == md_name, "Unsafe or non-local source_md path")
    require(bool(sections and blocks), "No sections or blocks in prepared_general")

    lines = source.splitlines(keepends=True)
    original_lines = [line.rstrip("\r\n") for line in lines]
    line_starts = []
    pos = 0
    for line in lines:
        line_starts.append(pos)
        pos += len(line)
    require(pos == len(source), "Source line offsets do not add up")

    heading_lines = {}
    heading_ids = set()
    for heading in sections:
        number = heading["line"]
        hid = heading["heading_id"]
        require(isinstance(number, int) and 1 <= number <= len(lines),
                f"Invalid heading line: {number}")
        require(number not in heading_lines and hid not in heading_ids,
                f"Duplicate heading number/id: {number} / {hid}")
        require(heading["start_char"] == line_starts[number - 1],
                f"Incorrect heading start_char: {hid}")
        require(heading["end_char"] ==
                line_starts[number - 1] + len(original_lines[number - 1]),
                f"Incorrect heading end_char: {hid}")
        heading_lines[number] = hid
        heading_ids.add(hid)

    expected_lines = {
        number for number, line in enumerate(original_lines, 1)
        if line.strip() and number not in heading_lines
    }
    covered_lines = Counter()
    records = []
    seen_block_ids = set()
    previous_end_char = -1

    for ordinal, block in enumerate(blocks, 1):
        block_id = block["block_id"]
        paragraph_id = f"{doc}-p{ordinal:04d}"
        require(block_id not in seen_block_ids, f"Duplicate block_id: {block_id}")
        seen_block_ids.add(block_id)
        require(block_id == f"{doc}-b{ordinal:04d}",
                f"Unexpected block order/ID: {block_id}")

        start = block["start_char"]
        end = block["end_char"]
        first = block["start_line"]
        last = block["end_line"]
        require(isinstance(start, int) and isinstance(end, int) and
                0 <= start < end <= len(source),
                f"Invalid character span: {block_id}")
        require(start >= previous_end_char,
                f"Overlapping source blocks: {block_id}")
        require(isinstance(first, int) and isinstance(last, int) and
                1 <= first <= last <= len(lines),
                f"Invalid line span: {block_id}")
        require(start == line_starts[first - 1], f"Bad start line/char: {block_id}")
        require(end == line_starts[last - 1] + len(original_lines[last - 1]),
                f"Bad end line/char: {block_id}")
        require(source[start:end] == block["text"],
                f"Original Markdown differs from source block: {block_id}")
        require(block["source_md"] == md_name,
                f"Different Markdown filename in {block_id}")
        require(block["section_type"] in VALID_TYPES,
                f"Unexpected section_type in {block_id}: {block['section_type']}")
        require(block["heading_id"] is None or block["heading_id"] in heading_ids,
                f"Unknown heading_id in {block_id}")

        for number in range(first, last + 1):
            if original_lines[number - 1].strip():
                require(number not in heading_lines,
                        f"Heading included in paragraph body: {block_id}")
                covered_lines[number] += 1
        previous_end_char = end

        records.append({
            "paragraph_id": paragraph_id,
            "source_block_ref": block_id,
            "source": "SRC_MD",
            "source_md": md_name,
            "md_sha256": source_sha,
            "section": block["section"],
            "section_type": block["section_type"],
            "root_section": block["root_section"],
            "heading_id": block["heading_id"],
            "start_line": first,
            "end_line": last,
            "start_char": start,
            "end_char": end,
            "text": block["text"],
            "image_refs": block.get("image_refs", []),
            "contains_html_table": block.get("contains_html_table", False),
            "contains_math": block.get("contains_math", False),
        })

    missing = sorted(expected_lines - set(covered_lines))
    extra = sorted(set(covered_lines) - expected_lines)
    repeated = sorted(n for n, count in covered_lines.items() if count != 1)
    require(not missing and not extra and not repeated,
            f"Source line coverage failed: missing={missing[:12]}, "
            f"extra={extra[:12]}, duplicates={repeated[:12]}")

    stats = dict(sorted(Counter(r["section_type"] for r in records).items()))
    audit = {
        "document_id": doc,
        "source_md": md_name,
        "md_sha256": source_sha,
        "index_source": "prepared_general/blocks.jsonl",
        "paragraph_count": len(records),
        "total_source_lines": len(lines),
        "heading_line_count": len(heading_lines),
        "content_line_count": len(expected_lines),
        "covered_content_line_count": len(covered_lines),
        "content_line_coverage_passed": True,
        "char_span_round_trip_passed": True,
        "paragraphs_by_section_type": stats,
        "unknown_science_paragraph_count": stats.get("other", 0),
        "uncovered_content_lines": [],
        "duplicate_content_lines": [],
        "offset_unit": (
            "Unicode code points in UTF-8-SIG decoded Markdown; "
            "end_char exclusive"
        ),
        "note": (
            "Structurally verified Markdown locations only. "
            "No PDF, figure interpretation, scientific fact verification, "
            "semantic planning or knowledge extraction."
        ),
    }
    return records, audit


def check_legacy(records, legacy_file, source_sha):
    """Reject changed ID -> source-span mappings if an old index exists."""
    if not legacy_file.is_file():
        return {
            "status": "not_present",
            "checked_paragraphs": 0,
            "mismatched_paragraphs": 0,
        }

    legacy = read_jsonl(legacy_file)
    require(len(legacy) == len(records),
            f"Legacy index count differs: {len(legacy)} != {len(records)}. "
            "Do not reuse previous paragraph IDs without an explicit migration.")
    for n, (old, new) in enumerate(zip(legacy, records), 1):
        for key in ("paragraph_id", "start_char", "end_char",
                    "start_line", "end_line", "text"):
            require(old.get(key) == new.get(key),
                    f"Legacy paragraph #{n} changed {key}. "
                    "Review/migrate evidence references before proceeding.")
        require(old.get("md_sha256") == source_sha,
                f"Legacy paragraph #{n} has a different Markdown SHA-256")
    return {
        "status": "identical_id_and_source_spans",
        "checked_paragraphs": len(records),
        "mismatched_paragraphs": 0,
    }


def run(args):
    root = Path(args.root).resolve()
    doc = "polymer_fluorinated_" + args.paper.zfill(3)
    prepared = root / "outputs" / "prepared_general" / doc
    manifest_file = prepared / "manifest.json"
    section_file = prepared / "sections.jsonl"
    block_file = prepared / "blocks.jsonl"

    for path in (manifest_file, section_file, block_file):
        if not path.is_file():
            raise FileNotFoundError(
                f"Required prepared_general file missing: {path}. "
                "Run prepare_processed_paper_general.py first."
            )

    manifest = read_json(manifest_file)
    require(manifest.get("document_id") == doc,
            "Document ID differs from prepared_general manifest")
    name = manifest["source_md"]
    require(Path(name).name == name, "Unsafe source filename in manifest")
    md_file = root / "input" / "processed" / doc / name
    if not md_file.is_file():
        raise FileNotFoundError(md_file)

    md_bytes = md_file.read_bytes()
    source_sha = hashlib.sha256(md_bytes).hexdigest()
    source = md_bytes.decode("utf-8-sig")
    records, audit = build_position_records(
        source, source_sha, manifest,
        read_jsonl(section_file), read_jsonl(block_file),
    )

    # Old positioned data is read-only: mapping compatibility is mandatory.
    legacy_file = root / "outputs" / "positioned" / doc / "paragraphs.jsonl"
    audit["legacy_position_compatibility"] = check_legacy(
        records, legacy_file, source_sha
    )
    out_dir = root / "outputs" / "positioned_general" / doc
    outputs = {
        out_dir / "paragraphs.jsonl": jsonl(records),
        out_dir / "position_audit.json":
            json.dumps(audit, ensure_ascii=False, indent=2) + "\n",
    }

    print("PAPER:", doc)
    print("PARAGRAPHS:", len(records))
    print("SOURCE CONTENT LINES:", audit["content_line_count"])
    print("CHECK: SHA256 OK; source coverage OK; character offsets OK")
    print("LEGACY:", audit["legacy_position_compatibility"]["status"])
    print("SECTION TYPES:", audit["paragraphs_by_section_type"])
    if args.dry_run:
        print("DRY RUN: no file created or changed.")
        return

    conflicts = [
        str(path) for path, content in outputs.items()
        if path.exists() and path.read_bytes() != content.encode("utf-8")
    ]
    if conflicts:
        raise FileExistsError(
            "Existing position_general outputs differ; refusing overwrite: "
            + ", ".join(conflicts)
        )
    out_dir.mkdir(parents=True, exist_ok=True)
    for path, content in outputs.items():
        if path.exists():
            print("UNCHANGED:", path)
        else:
            path.write_text(content, encoding="utf-8")
            print("CREATED:", path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--paper", required=True, help="Paper number, e.g. 267")
    parser.add_argument("--root", default=".", help="Project root (default: cwd)")
    parser.add_argument("--dry-run", action="store_true",
                        help="Validate everything without writing outputs")
    args = parser.parse_args()
    require(args.paper.isdigit() and len(args.paper) <= 3,
            "--paper must be a numeric paper ID of at most 3 digits")
    run(args)


if __name__ == "__main__":
    main()
