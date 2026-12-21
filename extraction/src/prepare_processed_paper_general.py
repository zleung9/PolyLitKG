#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""PolyLitKG source-preserving, section-aware Markdown preparation.

Designed to coexist with, not overwrite, prepare_processed_paper.py.
Requires a matching parsed *_1.json in production mode.  --md-only is
for inspecting Markdown-only corpora, not for certifying PDF/JSON coverage.

Examples:
  python src/prepare_processed_paper_general.py input/processed/polymer_fluorinated_267
  python src/prepare_processed_paper_general.py input/processed/polymer_fluorinated_132 --md-only
  python src/prepare_processed_paper_general.py input/processed/polymer_fluorinated_132 --dry-run --md-only
"""
from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import json
import re
from pathlib import Path

MAX_CHARS = 2200
HEADING = re.compile(r"^ {0,3}(#{1,6})[ \t]+(.+?)[ \t]*$", re.UNICODE)
NUMBERED = re.compile(r"^\s*(\d+(?:\.\d+)*)(?:\.\s*|\s+)(\S.*)$")
STEP = re.compile(r"^\s*\(\d+\)\s+(.+)$")
FENCE = re.compile(r"^ {0,3}(`{3,}|~{3,})")
IMAGE = re.compile(r"!\[[^\]]*\]\(\s*(?:<(?P<angle>images/[^>]+)>|(?P<plain>images/(?:[^()]|\([^()]*\))+))\s*\)")
HTML_TABLE = re.compile(r"<table\b[^>]*>.*?</table\s*>", re.IGNORECASE | re.DOTALL)
SCIENCE = {"abstract", "introduction", "methods", "results", "conclusion", "other"}


def normalized(heading: str) -> str:
    h = heading.strip()
    h = re.sub(r"[*_`]", "", h)
    h = re.sub(r"\s+", " ", h).strip().strip(":. ").casefold()
    return h


def number_and_title(raw: str):
    match = NUMBERED.match(raw.strip())
    if match:
        return match.group(1), match.group(2).strip(), False
    match = STEP.match(raw.strip())
    if match:
        return None, match.group(1).strip(), True
    return None, raw.strip(), False


def heading_role(raw: str):
    """Return a major-root role only for *canonical* headings, not keyword hits."""
    name = normalized(raw)
    # Front matter and non-research back matter should never be routed as facts.
    if re.match(r"^(article\s*info|articleinfo|highlights?|graphical abstract|key\s*words?|keywords|index terms?)$", name):
        return "front_matter"
    if re.match(
        r"^(references?|bibliography|works cited|acknowledg\w*|credits?|credit\b.*|"
        r"cr[e]?dit\b.*|author contributions?\b.*|authors? information\b.*|"
        r"corresponding authors?\b.*|declarations?\b.*|conflicts? of interest\b.*|"
        r"competing interests?\b.*|funding\b.*|data availability\b.*|"
        r"associated content\b.*|supporting information\b.*|supplementary\b.*|"
        r"appendix\b.*|notes?|authors?)$",
        name,
    ):
        return "excluded"
    if name == "abstract":
        return "abstract"
    if name in {"introduction", "background"}:
        return "introduction"
    if name in {
        "methods", "methodology", "materials", "materials and methods", "material and methods",
        "experimental", "experimental section", "experiment section", "experimental methods",
        "experimental procedure", "experimental procedures", "experimental details",
        "experimental part", "experimental methods and materials", "experimental and methods",
    }:
        return "methods"
    if name in {
        "results", "result", "discussion", "discussions", "results and discussion",
        "result and discussion", "results and discussions", "result and discussions",
    }:
        return "results"
    if name in {"conclusion", "conclusions", "concluding remarks"}:
        return "conclusion"
    return None


def classify_headings(source: str):
    """Build a logical section tree even if all Markdown headings use '#'."""
    result = []
    cursor = 0
    in_fence = False
    fence_mark = None
    fence_len = 0
    current_root = "front_matter"
    current_root_title = None
    root_for_number = {}
    last_root_id = None
    last_numbered = {}  # tuples of number path -> heading id
    seen_first_heading = False

    for line_no, line in enumerate(source.splitlines(keepends=True), 1):
        stripped = line.rstrip("\r\n")
        fence = FENCE.match(stripped)
        match = HEADING.match(stripped) if not in_fence and not fence else None
        if match:
            raw = match.group(2).strip()
            number, label, is_step = number_and_title(raw)
            number_parts = tuple(number.split(".")) if number else ()
            role = heading_role(label)
            heading_id = f"h{len(result)+1:04d}"
            parent_heading_id = None
            if not seen_first_heading and role not in SCIENCE and role not in {"front_matter", "excluded"}:
                kind = "front_matter"
                root_title = raw
                logical_level = 0
                origin = "first_heading_title"
                seen_first_heading = True
            elif role == "excluded":
                kind = "excluded"
                current_root = "excluded"
                current_root_title = raw
                last_root_id = heading_id
                logical_level = 1
                root_title = raw
                origin = "administrative_heading"
            elif role == "front_matter":
                kind = "front_matter"
                current_root = "front_matter"
                current_root_title = raw
                last_root_id = heading_id
                logical_level = 1
                root_title = raw
                origin = "front_matter_heading"
            elif (number and len(number_parts) == 1) or (role in SCIENCE and not number and not is_step):
                kind = role or "other"
                current_root = kind
                current_root_title = raw
                last_root_id = heading_id
                root_title = raw
                logical_level = 1
                origin = "major_heading" if role else "unclassified_major_heading"
                if number and len(number_parts) == 1:
                    root_for_number[number_parts[0]] = (kind, raw, heading_id)
            elif number and len(number_parts) > 1:
                top = number_parts[0]
                if top in root_for_number:
                    kind, root_title, parent_heading_id = root_for_number[top]
                else:
                    kind = current_root if current_root in SCIENCE else "other"
                    root_title = current_root_title or raw
                    parent_heading_id = last_root_id
                if number_parts[:-1] in last_numbered:
                    parent_heading_id = last_numbered[number_parts[:-1]]
                logical_level = len(number_parts)
                origin = "numbered_child_inherits_parent"
            else:
                kind = current_root
                root_title = current_root_title or raw
                parent_heading_id = last_root_id
                logical_level = 3 if is_step else 2
                origin = "unnumbered_child_inherits_context"
            if number:
                last_numbered[number_parts] = heading_id
            result.append({
                "heading_id": heading_id,
                "raw_heading": raw,
                "section": raw,
                "label": label,
                "section_type": kind,
                "root_section": root_title,
                "section_origin": origin,
                "number": number,
                "is_step_heading": is_step,
                "physical_markdown_level": len(match.group(1)),
                "logical_level": logical_level,
                "parent_heading_id": parent_heading_id,
                "line": line_no,
                "start_char": cursor,
                "end_char": cursor + len(stripped),
            })
        if fence:
            marker = fence.group(1)
            if not in_fence:
                in_fence = True
                fence_mark = marker[0]
                fence_len = len(marker)
            elif marker[0] == fence_mark and len(marker) >= fence_len:
                in_fence = False
        cursor += len(line)
    return result


def image_refs(text):
    return [match.group("angle") or match.group("plain") for match in IMAGE.finditer(text)]


def parse_document(source: str, document_id: str, source_md: str):
    """Returns all source blocks (including excluded blocks) and verifiable audit."""
    headings = classify_headings(source)
    heading_by_line = {h["line"]: h for h in headings}
    blocks = []
    paragraph_lines = []
    first_offset = first_line = last_offset = last_line = None
    context = {"section": "Front matter", "section_type": "front_matter", "root_section": "Front matter", "heading_id": None}
    content_lines = set()
    char_offset = 0
    html_table_depth = 0
    display_math_depth = 0
    fence_char = None
    fence_width = 0

    def flush():
        nonlocal paragraph_lines, first_offset, first_line, last_offset, last_line
        if paragraph_lines:
            full_text = source[first_offset:last_offset]
            assert full_text.strip()
            blocks.append({
                "block_id": f"{document_id}-b{len(blocks)+1:04d}",
                "source_md": source_md,
                "heading_id": context["heading_id"],
                "section": context["section"],
                "section_type": context["section_type"],
                "root_section": context["root_section"],
                "start_line": first_line,
                "end_line": last_line,
                "start_char": first_offset,
                "end_char": last_offset,
                "text": full_text,
                "image_refs": image_refs(full_text),
                "contains_html_table": bool(re.search(r"<table\b", full_text, re.I)),
                "contains_math": "$$" in full_text,
            })
            paragraph_lines = []
            first_offset = first_line = last_offset = last_line = None

    for i, line in enumerate(source.splitlines(keepends=True), 1):
        stripped = line.rstrip("\r\n")
        if i in heading_by_line:
            flush()
            heading = heading_by_line[i]
            context = {
                "section": heading["section"],
                "section_type": heading["section_type"],
                "root_section": heading["root_section"],
                "heading_id": heading["heading_id"],
            }
        elif not stripped.strip() and not (html_table_depth or display_math_depth or fence_char):
            flush()
        else:
            if stripped.strip():
                content_lines.add(i)
            if first_offset is None:
                first_offset = char_offset
                first_line = i
            last_offset = char_offset + len(stripped)
            last_line = i
            paragraph_lines.append(i)
            # Avoid separating multi-line HTML tables, display math and code fences.
            html_table_depth = max(0, html_table_depth + len(re.findall(r"<table\b", stripped, re.I)) - len(re.findall(r"</table\s*>", stripped, re.I)))
            display_math_depth = (display_math_depth + stripped.count("$$")) % 2
            fence = FENCE.match(stripped)
            if fence:
                marker = fence.group(1)
                if not fence_char:
                    fence_char, fence_width = marker[0], len(marker)
                elif fence_char == marker[0] and len(marker) >= fence_width:
                    fence_char, fence_width = None, 0
        char_offset += len(line)
    flush()
    # Inline abstracts are common in MDPI and ACS exports.  Reclassify the
    # exact original blocks, never rewrite their contents or offsets.
    inline_abstract = False
    abstract_heading_id = None
    for block in blocks:
        if block["section_type"] != "front_matter":
            inline_abstract = False
            continue
        text = block["text"].strip()
        is_inline_abstract = bool(re.match(r"^\s*(?:\*{1,2})?abstract(?:\*{1,2})?\s*:\s*", text, re.I))
        is_metadata_or_image = bool(re.match(
            r"^(?:keywords?|key words|cite this|citation|received|revised|accepted|"
            r"published|copyright|academic editors?|correspondence|article recommendations)\b",
            text, re.I,
        )) or text.startswith("![")
        if is_inline_abstract:
            inline_abstract = True
            abstract_heading_id = block["heading_id"]
        elif (not inline_abstract or block["heading_id"] != abstract_heading_id
              or is_metadata_or_image):
            inline_abstract = False
        if inline_abstract:
            block["section_type"] = "abstract"
            block["section"] = "Abstract (inline)"
            block["root_section"] = "Abstract (inline)"

    assert char_offset == len(source)
    lines = source.splitlines()
    expected_content = {
        i for i, line in enumerate(lines, 1)
        if line.strip() and i not in heading_by_line
    }
    reconstructed = Counter()
    for b in blocks:
        assert source[b["start_char"]:b["end_char"]] == b["text"]
        for i in range(b["start_line"], b["end_line"] + 1):
            if lines[i-1].strip() and i not in heading_by_line:
                reconstructed[i] += 1
    assert expected_content == set(reconstructed)
    assert all(n == 1 for n in reconstructed.values())
    by_type = Counter(b["section_type"] for b in blocks)
    lines_by_type = Counter()
    for b in blocks:
        for i in range(b["start_line"], b["end_line"]+1):
            if i in content_lines:
                lines_by_type[b["section_type"]] += 1
    audit = {
        "total_source_lines": len(source.splitlines()),
        "heading_count": len(headings),
        "source_content_lines": len(expected_content),
        "covered_content_lines": len(reconstructed),
        "source_content_line_coverage_passed": (
            expected_content == set(reconstructed)
            and all(n == 1 for n in reconstructed.values())
        ),
        "uncovered_source_lines": sorted(expected_content - set(reconstructed)),
        "duplicate_coverage_source_lines": sorted(i for i, n in reconstructed.items() if n != 1),
        "character_span_round_trip_passed": True,
        "blocks_by_section_type": dict(sorted(by_type.items())),
        "content_lines_by_section_type": dict(sorted(lines_by_type.items())),
        "science_eligible_lines": sum(v for k, v in lines_by_type.items() if k in SCIENCE),
        "unknown_science_lines": lines_by_type["other"],
        "non_science_lines": sum(v for k, v in lines_by_type.items() if k not in SCIENCE),
    }
    return headings, blocks, audit


def make_chunks(blocks, doc_id: str, source_md: str, max_chars: int = MAX_CHARS):
    chunks = []
    current = None

    def finish():
        nonlocal current
        if current is None:
            return
        current["chunk_id"] = f"{doc_id}-c{len(chunks)+1:04d}"
        current["char_count"] = len(current["text"])
        current["oversized"] = current["char_count"] > max_chars
        current["image_refs"] = sorted(set(current["image_refs"]))
        chunks.append(current)
        current = None

    for block in blocks:
        if block["section_type"] not in SCIENCE:
            continue
        if current is not None and (
            current["heading_id"] != block["heading_id"]
            or len(current["text"]) + len(block["text"]) + 2 > max_chars
        ):
            finish()
        if current is None:
            current = {
                "document_id": doc_id,
                "source_md": source_md,
                "section": block["section"],
                "section_type": block["section_type"],
                "root_section": block["root_section"],
                "heading_id": block["heading_id"],
                "text": block["text"],
                "image_refs": list(block["image_refs"]),
                "block_refs": [block["block_id"]],
                "source_spans": [[block["start_char"], block["end_char"]]],
            }
        else:
            current["text"] += "\n\n" + block["text"]
            current["image_refs"].extend(block["image_refs"])
            current["block_refs"].append(block["block_id"])
            current["source_spans"].append([block["start_char"], block["end_char"]])
    finish()
    return chunks


def parsed_json_tables(json_path: Path, document_id: str):
    raw_items = json.loads(json_path.read_text(encoding="utf-8-sig"))
    if not isinstance(raw_items, list):
        raise ValueError("Expected a list of parsed page blocks in *_1.json")
    tables = []
    pages = []
    for item in raw_items:
        if not isinstance(item, dict):
            continue
        if isinstance(item.get("page_idx"), int):
            pages.append(item["page_idx"])
        if item.get("type") != "table":
            continue
        caption = item.get("table_caption") or []
        if isinstance(caption, str):
            caption = [caption]
        page_idx = item.get("page_idx")
        tables.append({
            "document_id": document_id,
            "table_id": f"{document_id}-t{len(tables)+1:03d}",
            "page": page_idx + 1 if isinstance(page_idx, int) else None,
            "caption": " ".join(map(str, caption)),
            "html": item.get("table_body", ""),
            "image_ref": item.get("img_path"),
            "source_json": json_path.name,
        })
    return tables, max(pages) + 1 if pages else None


def jsonl(rows):
    return "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows)


def build(md_path: Path, json_path: Path | None, paper_dir: Path, doc_id: str, max_chars: int):
    raw = md_path.read_bytes()
    source = raw.decode("utf-8-sig")
    source_hash = hashlib.sha256(raw).hexdigest()
    sections, blocks, audit = parse_document(source, doc_id, md_path.name)
    chunks = make_chunks(blocks, doc_id, md_path.name, max_chars=max_chars)
    if not chunks:
        raise ValueError("No eligible scientific text blocks found; check the headings")
    json_tables, page_count = parsed_json_tables(json_path, doc_id) if json_path else ([], None)
    html_tables = []
    for idx, m in enumerate(HTML_TABLE.finditer(source), 1):
        html_tables.append({
            "document_id": doc_id,
            "table_id": f"{doc_id}-mdtable{idx:03d}",
            "source_md": md_path.name,
            "start_char": m.start(),
            "end_char": m.end(),
            "html": m.group(0),
        })
    images = image_refs(source)
    unique_images = sorted(set(images))
    missing_images = []
    if json_path is not None:
        missing_images = [img for img in unique_images if not (paper_dir / img).is_file()]
    audit.update({
        "document_id": doc_id,
        "source_md": md_path.name,
        "md_sha256": source_hash,
        "eligible_chunk_count": len(chunks),
        "oversized_chunk_count": sum(c["oversized"] for c in chunks),
        "unknown_scientific_section_count": sum(h["section_type"] == "other" for h in sections),
        "markdown_html_table_count": len(html_tables),
        "json_table_count": len(json_tables),
        "image_reference_occurrences": len(images),
        "image_reference_unique_count": len(unique_images),
        "classification_mode": "hierarchical_conservative",
        "pdf_verification_performed": False,
    })
    manifest = {
        "document_id": doc_id,
        "title": sections[0]["raw_heading"] if sections else "",
        "source_md": md_path.name,
        "source_json": json_path.name if json_path else None,
        "md_sha256": source_hash,
        "page_count_from_json": page_count,
        "chunk_count": len(chunks),
        "table_count": len(json_tables),
        "markdown_html_table_count": len(html_tables),
        "image_reference_count": len(unique_images),
        "image_reference_occurrences": len(images),
        "missing_image_count": len(missing_images) if json_path else None,
        "missing_images": missing_images if json_path else None,
        "sections_in_chunks": list(dict.fromkeys(c["section"] for c in chunks)),
        "md_only_audit": json_path is None,
        "note": (
            "Source spans index UTF-8-SIG decoded Markdown Unicode code points (end-exclusive); "
            "HTML tables and figures have NOT been scientifically interpreted or PDF-verified. "
            "Unknown scientific headings are retained as 'other'."
        ),
    }
    files = {
        "manifest.json": json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
        "chunks.jsonl": jsonl(chunks),
        "tables.jsonl": jsonl(json_tables),
        "markdown_tables.jsonl": jsonl(html_tables),
        "sections.jsonl": jsonl(sections),
        "blocks.jsonl": jsonl(blocks),
        "structure_audit.json": json.dumps(audit, ensure_ascii=False, indent=2) + "\n",
    }
    return files, manifest, audit


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paper_dir", help="Directory containing one *_1.md (and matching _1.json unless --md-only)")
    parser.add_argument("--output", help="New output directory; defaults to outputs/prepared_general/<paper id>")
    parser.add_argument("--md-only", action="store_true", help="Only audit Markdown; PDF/JSON fields remain unverified")
    parser.add_argument("--dry-run", action="store_true", help="Print checks without writing files")
    parser.add_argument("--overwrite", action="store_true", help="Explicitly permit rewriting differing output files")
    parser.add_argument("--max-chars", type=int, default=MAX_CHARS)
    args = parser.parse_args()
    root = Path(args.paper_dir).resolve()
    if not root.is_dir():
        parser.error(f"Paper directory not found: {root}")
    md_files = sorted(root.glob("*.md"))
    if len(md_files) != 1:
        parser.error(f"Expected exactly one Markdown in {root}; found {len(md_files)}")
    md_path = md_files[0]
    json_path = None
    if not args.md_only:
        json_path = md_path.with_suffix(".json")
        if not json_path.is_file():
            parser.error(f"Matching layout JSON not found: {json_path}")
    doc_id = root.name
    output = Path(args.output).resolve() if args.output else Path.cwd() / "outputs" / "prepared_general" / doc_id
    if args.max_chars < 300:
        parser.error("--max-chars must be >= 300")
    files, manifest, audit = build(md_path, json_path, root, doc_id, args.max_chars)
    print(f"DOC: {doc_id}; sections={audit['heading_count']}; science chunks={manifest['chunk_count']}")
    print(f"SOURCE COVERAGE: {audit['covered_content_lines']}/{audit['source_content_lines']} non-heading content lines")
    print(f"SCIENCE LINES: {audit['science_eligible_lines']}; OTHER LINES: {audit['unknown_science_lines']}")
    print(f"HTML TABLES: {audit['markdown_html_table_count']}; JSON TABLES: {audit['json_table_count']}")
    print(f"OVERSIZED ATOMIC CHUNKS: {audit['oversized_chunk_count']}; figures: {audit['image_reference_occurrences']} references")
    if args.dry_run:
        print("DRY RUN: no files written")
        return
    if output.exists() and not args.overwrite:
        conflicts = [name for name, content in files.items()
                     if (output / name).exists() and (output / name).read_bytes() != content.encode("utf-8")]
        if conflicts:
            parser.error(f"Output differs, no overwrite performed: {conflicts}")
    output.mkdir(parents=True, exist_ok=True)
    for name, content in files.items():
        path = output / name
        if path.exists() and path.read_bytes() == content.encode("utf-8"):
            continue
        path.write_text(content, encoding="utf-8")
    print(f"SAVED: {output}")


if __name__ == "__main__":
    main()
