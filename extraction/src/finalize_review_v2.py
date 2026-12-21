#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""PolyLitKG Review V2: preserve statistics + unresolved issues; minimize report.

Usage from the PolyLitKG-E2E project root:
    python src/finalize_review_v2.py \
      --kg outputs/normalized_simulated/polymer_fluorinated_267/paper_kg.json \
      --review outputs/normalized_simulated/polymer_fluorinated_267/paper_kg_review.json \
      --md input/processed/polymer_fluorinated_267/fluorinatedpolymer_267_1.md \
      --dry-run

Remove --dry-run to write paper_kg_review_v2.json and a separate
paper_kg_review_v2_audit.json next to the original. Input files are read-only;
overwriting existing output requires the explicit --overwrite flag.

No external libraries, no LLM, no Neo4j connection.
"""
from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import sys
from typing import Any


class VerificationError(ValueError):
    pass


def fail(message: str) -> None:
    raise VerificationError(message)


def load_json(path: Path) -> dict:
    if not path.is_file():
        raise FileNotFoundError(path)
    doc = json.loads(path.read_text(encoding="utf-8-sig"))
    if not isinstance(doc, dict):
        fail(f"Expected a JSON object: {path}")
    return doc


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def identical_counts(expected: dict, actual: Counter, label: str) -> None:
    if dict(expected) != dict(actual):
        different = {
            key: {"review": expected.get(key, 0), "graph": actual.get(key, 0)}
            for key in sorted(set(expected) | set(actual))
            if expected.get(key, 0) != actual.get(key, 0)
        }
        fail(f"{label} differs from KG: {different}")


def normalized_statistic(source_stats: Any, by_nodes: Counter, by_edges: Counter,
                         by_property: Counter, node_total: int, edge_total: int) -> dict:
    """Keep D unchanged if supplied; derive a fresh D only if completely absent."""
    if source_stats is None:
        return {
            "total_graph_nodes": node_total,
            "total_edges": edge_total,
            "node_statistics": {"by_type": dict(sorted(by_nodes.items()))},
            "edge_statistics": {"by_type": dict(sorted(by_edges.items()))},
            "result_statistics": {"by_property": dict(sorted(by_property.items()))},
        }
    if not isinstance(source_stats, dict):
        fail("graph_statistics is not a JSON object")
    if source_stats.get("total_graph_nodes") != node_total:
        fail(f"graph_statistics.total_graph_nodes mismatch: review "
             f"{source_stats.get('total_graph_nodes')} != graph {node_total}")
    if source_stats.get("total_edges") != edge_total:
        fail(f"graph_statistics.total_edges mismatch: review "
             f"{source_stats.get('total_edges')} != graph {edge_total}")
    for section, actual, label in (
        ("node_statistics", by_nodes, "node_statistics.by_type"),
        ("edge_statistics", by_edges, "edge_statistics.by_type"),
        ("result_statistics", by_property, "result_statistics.by_property"),
    ):
        data = source_stats.get(section)
        if not isinstance(data, dict) or not isinstance(data.get(
                "by_property" if section == "result_statistics" else "by_type"), dict):
            fail(f"Missing {label} in original Review; cannot preserve it safely")
        identical_counts(data["by_property" if section == "result_statistics"
                              else "by_type"], actual, label)
    return source_stats


def source_md_hash(kg: dict, previous: dict) -> str | None:
    candidates = []
    for item in kg.get("sources", []):
        if (isinstance(item, dict)
                and item.get("source_type") in ("markdown", "md")
                and item.get("sha256")):
            candidates.append(str(item["sha256"]))
    if previous.get("source_md_sha256"):
        candidates.append(str(previous["source_md_sha256"]))
    if len(set(candidates)) > 1:
        fail("Conflicting Markdown hashes between KG sources and prior Review")
    return candidates[0] if candidates else None


def verify_evidence_source(evidence: list[dict], md: Path | None,
                           expected_hash: str | None) -> tuple[str, dict]:
    if md is None:
        return "not_checked", {"reason": "--md not supplied; location was not verified"}
    if not md.is_file():
        raise FileNotFoundError(md)
    digest = sha256(md)
    if expected_hash is None:
        fail("No Markdown source SHA-256 in KG/Review; cannot verify file identity")
    if digest != expected_hash:
        fail("Markdown SHA-256 differs from the KG/Review source record")
    rows = md.read_text(encoding="utf-8-sig").splitlines()
    quoted = 0
    bad = []
    for node in evidence:
        src = node.get("source", {})
        if not isinstance(src, dict):
            bad.append({"id": node.get("index"), "problem": "source is not an object"})
            continue
        start = src.get("line_start")
        end = src.get("line_end", start)
        excerpt = src.get("text_excerpt")
        if (not isinstance(start, int) or not isinstance(end, int)
                or not 1 <= start <= end <= len(rows)):
            bad.append({"id": node.get("index"), "problem": "line span invalid"})
            continue
        if not isinstance(excerpt, str) or not excerpt.strip():
            bad.append({"id": node.get("index"), "problem": "missing excerpt"})
            continue
        original = "\n".join(rows[start - 1:end])
        if excerpt not in original and " ".join(excerpt.split()) not in " ".join(original.split()):
            bad.append({"id": node.get("index"), "problem": "excerpt absent from claimed lines"})
            continue
        if src.get("md_sha256") and src["md_sha256"] != digest:
            bad.append({"id": node.get("index"), "problem": "evidence source SHA differs"})
            continue
        quoted += 1
    return ("passed" if not bad else "failed"), {
        "source_md": str(md),
        "source_md_sha256": digest,
        "evidence_with_verified_quote_and_line": quoted,
        "evidence_total": len(evidence),
        "invalid_evidence_locations": bad,
        "note": "Quote+line existence only; does NOT establish scientific entailment",
    }


def pdf_verification_status(previous: dict) -> str:
    """Never invent PDF/figure verification on a legacy offline example."""
    old_summary = previous.get("verification_summary") or {}
    if isinstance(old_summary, dict) and old_summary.get("pdf_figure_fact_verification") == "passed":
        return "passed"  # Trust only an explicit, existing QA declaration.
    checks = previous.get("checks", [])
    if isinstance(checks, list):
        names = {x.get("name"): x.get("passed") for x in checks if isinstance(x, dict)}
        if names.get("scientific_fact_verified_against_figures") is True:
            return "passed"
        if names.get("figure_curves_quantitatively_verified") is True:
            return "passed"
    return "not_completed"


def build_review_v2(kg: dict, previous: dict, md: Path | None = None) -> tuple[dict, dict]:
    doc = kg.get("document")
    nodes = kg.get("nodes")
    edges = kg.get("edges")
    if not isinstance(doc, dict) or not isinstance(nodes, list) or not isinstance(edges, list):
        fail("Expected KG.document, KG.nodes[] and KG.edges[]")
    paper_id = doc.get("paper_id")
    if not isinstance(paper_id, str) or not paper_id:
        fail("Missing KG.document.paper_id")
    if previous.get("paper_id") and previous["paper_id"] != paper_id:
        fail(f"Review paper_id {previous['paper_id']} != KG paper_id {paper_id}")
    if not isinstance(previous.get("issues", []), list):
        fail("Review.issues must be an array")

    identities: set[str] = set()
    index_to_node = {}
    for num, node in enumerate(nodes, 1):
        if not isinstance(node, dict):
            fail(f"Node #{num} is not an object")
        index = node.get("index")
        if not isinstance(index, str) or not index:
            fail(f"Node #{num} lacks a valid index")
        if index in identities:
            fail(f"Duplicate node index: {index}")
        if not isinstance(node.get("type"), str) or not node["type"].strip():
            fail(f"Node {index} lacks a valid type")
        identities.add(index)
        index_to_node[index] = node
    node_types = Counter(str(n.get("type") or "MISSING_TYPE") for n in nodes)
    result_types = Counter(str(n.get("property") or "MISSING_PROPERTY")
                           for n in nodes if n.get("type") in ("表征结果", "性能结果"))
    edge_types = Counter(str(e.get("type") or "MISSING_TYPE") for e in edges
                         if isinstance(e, dict))
    evidence = [n for n in nodes if n.get("type") == "原文证据"]
    evidence_ids = {n["index"] for n in evidence}
    invalid_edges = []
    dangling_evidence = []
    business_total = 0
    for num, edge in enumerate(edges, 1):
        if not isinstance(edge, dict):
            invalid_edges.append({"edge": num, "error": "not an object"})
            continue
        if not isinstance(edge.get("type"), str) or not edge["type"].strip():
            invalid_edges.append({"edge": num, "error": "missing relation type"})
            continue
        a, b = edge.get("from_index"), edge.get("to_index")
        if not isinstance(a, str) or not isinstance(b, str) or a not in identities or b not in identities:
            invalid_edges.append({"edge": num, "error": "missing endpoint"})
            continue
        if edge.get("type") != "支持":
            business_total += 1
            refs = edge.get("evidence_refs")
            if not isinstance(refs, list) or not refs:
                dangling_evidence.append({"edge": num, "error": "missing evidence_refs"})
            else:
                wrong = [x for x in refs if x not in evidence_ids]
                if wrong:
                    dangling_evidence.append({"edge": num, "error": "invalid evidence_refs", "refs": wrong})
        elif a not in evidence_ids:
            invalid_edges.append({"edge": num, "error": "support edge does not originate from Evidence"})
    if invalid_edges or dangling_evidence:
        fail(f"KG graph/edge evidence structural errors: "
             f"edges={invalid_edges[:6]}, evidence={dangling_evidence[:6]}")

    # Copy D as-is after comparing all its values with the actual graph.
    stats = normalized_statistic(previous.get("graph_statistics"), node_types,
                                 edge_types, result_types, len(nodes), len(edges))
    source_hash = source_md_hash(kg, previous)
    evidence_status, evidence_detail = verify_evidence_source(evidence, md, source_hash)
    planning = previous.get("planning_statistics") or {}
    if not isinstance(planning, dict):
        planning = {}
    coverage = planning.get("eligible_paragraph_coverage")
    if not isinstance(coverage, (int, float)) or not (0 <= coverage <= 1):
        coverage = None
    simulation = previous.get("simulation")
    if simulation is not None and not isinstance(simulation, bool):
        fail("Review.simulation must be a boolean or absent")
    pdf_status = pdf_verification_status(previous)

    # Import decision is deliberately conservative: it requires a separate
    # scientific quality gate, not just correct JSON/line references.
    approval = previous.get("overall_status") in (
        "approved_for_production", "verified_ready_for_import")
    resolved_statuses = {
        "resolved", "auto_corrected", "source_conflict_confirmed",
        "no_action_required", "not_an_error", "verified"
    }
    remaining_issues = [item for item in previous.get("issues", [])
                        if not isinstance(item, dict) or item.get("status") not in resolved_statuses]
    import_ready = bool(
        simulation is False and approval and evidence_status == "passed"
        and pdf_status == "passed" and not remaining_issues
    )
    status = previous.get("overall_status")
    if not status:
        status = "review_missing_or_not_approved" if not previous else "needs_review"

    out = {
        "paper_id": paper_id,
        "input_file": "paper_kg.json",
        "simulation": simulation,
        "overall_status": status,
        "source_md_sha256": source_hash,
        "graph_statistics": stats,
        "verification_summary": {
            "graph_structure": "passed",
            "evidence_location": evidence_status,
            "scientific_paragraph_coverage": coverage,
            "pdf_figure_fact_verification": pdf_status,
            "production_import_ready": import_ready,
        },
        "issues": previous.get("issues", []),
    }
    audit = {
        "notes": (
            "Internal provenance/validation log; excluded from final Review V2. "
            "Structural checks and verbatim quote matching do not establish "
            "scientific correctness or imply LLM extraction."
        ),
        "paper_id": paper_id,
        "source_md_sha256": source_hash,
        "original_review_present": bool(previous),
        "review_top_level_keys_before": sorted(previous),
        "report_top_level_keys_after": list(out),
        "source_kg_node_count": len(nodes),
        "source_kg_edge_count": len(edges),
        "evidence_node_count": len(evidence),
        "business_edge_count": business_total,
        "graph_structure_checked": True,
        "all_business_edges_have_valid_evidence_refs": True,
        "evidence_check": evidence_detail,
        "issues_preserved_unchanged": out["issues"] == previous.get("issues", []),
        "unresolved_issues_at_import_gate": len(remaining_issues),
        "graph_statistics_preserved_unchanged": (
            out["graph_statistics"] == previous["graph_statistics"]
            if "graph_statistics" in previous else None
        ),
        "review_status_policy": (
            "Never mark an unreviewed/offline simulation ready for production; "
            "approval requires independently recorded status and PDF verification."
        ),
    }
    return out, audit


def write_json(path: Path, doc: dict) -> None:
    path.write_text(json.dumps(doc, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--kg", type=Path, required=True, help="Single paper_kg.json")
    cli.add_argument("--review", type=Path, help="Existing review JSON; do not use a review from another paper")
    cli.add_argument("--md", type=Path, help="Original primary Markdown; required for evidence location verification")
    cli.add_argument("--out", type=Path, help="New output; default beside --kg: paper_kg_review_v2.json")
    cli.add_argument("--dry-run", action="store_true", help="Validate only; do not write any files")
    cli.add_argument("--overwrite", action="store_true", help="Explicitly replace a previous V2 output; never original input")
    args = cli.parse_args(argv)

    kgpath = args.kg.resolve()
    review_path = args.review.resolve() if args.review else kgpath.with_name("paper_kg_review.json")
    outpath = (args.out if args.out else kgpath.with_name("paper_kg_review_v2.json")).resolve()
    auditpath = outpath.with_name(outpath.stem + "_audit.json")
    protected = {kgpath, review_path if review_path.is_file() else kgpath}
    if outpath in protected or auditpath in protected or outpath == auditpath:
        fail("Refusing to overwrite source KG/Review. Choose a V2 output path.")
    kg = load_json(kgpath)
    previous = load_json(review_path) if review_path.is_file() else {}
    report, audit = build_review_v2(kg, previous, args.md.resolve() if args.md else None)
    audit["kg_path"] = str(kgpath)
    audit["kg_sha256"] = sha256(kgpath)
    audit["prior_review_path"] = str(review_path) if review_path.is_file() else None
    audit["prior_review_sha256"] = sha256(review_path) if review_path.is_file() else None
    audit["review_v2_filename"] = outpath.name
    audit["report_v2_hash_after_serialization"] = hashlib.sha256(
        (json.dumps(report, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    ).hexdigest()
    total_issues = len(report["issues"])
    severity = dict(Counter(x.get("severity", "unspecified") for x in report["issues"] if isinstance(x, dict)))
    print(f"PAPER: {report['paper_id']}")
    print(f"KG: nodes={len(kg['nodes'])}, edges={len(kg['edges'])}; Review issues={total_issues} {severity}")
    print("CHECK: graph statistics match KG; IDs/endpoints/evidence refs valid")
    print("EVIDENCE LOCATION:", report["verification_summary"]["evidence_location"])
    print("PDF / FIGURES:", report["verification_summary"]["pdf_figure_fact_verification"])
    print("SIMULATION:", report["simulation"])
    print("PRODUCTION IMPORT READY:", report["verification_summary"]["production_import_ready"])
    if args.dry_run:
        print("DRY RUN: no files written")
        return 0
    for p in (outpath, auditpath):
        if p.exists() and not args.overwrite:
            fail(f"Output already exists: {p}; specify --overwrite only if intentional")
    outpath.parent.mkdir(parents=True, exist_ok=True)
    write_json(outpath, report)
    write_json(auditpath, audit)
    print("SAVED:", outpath)
    print("SAVED:", auditpath)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (VerificationError, FileNotFoundError, json.JSONDecodeError, OSError) as exc:
        print("ERROR:", exc, file=sys.stderr)
        sys.exit(2)
