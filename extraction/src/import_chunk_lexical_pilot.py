#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Add a separately versioned lexical layer to the verified 15-paper pilot.
Default: offline preflight. --execute: atomic lexical graph write + vector index.
--check: read-only validation. --query: read-only local BGE-M3 semantic search.
Requires the existing src/import_pilot_neo4j.py from the pilot fusion package.
Never modifies old nodes/relationships, deletes data, or calls an extraction LLM.
"""
from __future__ import annotations
import argparse, collections, datetime, getpass, hashlib, json, math, os, sys, time
from pathlib import Path
import import_pilot_neo4j as base

PARENT = "pilot_v1_bd8e695fe167053f"
LABEL = "PolyLitKG_PilotChunk"
INDEX = "polylitkg_pilot_chunk_embedding"
CONSTRAINT = "polylitkg_pilot_chunk_uid"
TYPES = ("FROM_DOCUMENT", "NEXT_CHUNK", "CONTAINS_EVIDENCE")
WEIGHTS = "b5e0ce3470abf5ef3831aa1bd5553b486803e83251590ab7ff35a117cf6aad38"
MODEL = "BAAI/bge-m3"
require, read, compact, digest = base.require, base.read, base.compact, base.digest

def sha_file(p):
    h = hashlib.sha256()
    with p.open("rb") as f:
        for block in iter(lambda: f.read(8*1024*1024), b""):
            h.update(block)
    return h.hexdigest()

def prepare(root):
    directory = root / "outputs/fusion_pilot_v1"
    ds, old_nodes, old_edges, fusion_audit = base.load_projection(directory)
    g = read(directory / "corpus_graph.json")
    embdir = root / "outputs/chunk_embedding_pilot_v1"
    a = read(embdir / "embedding_audit.json")
    ep = embdir / "chunk_embeddings.jsonl"
    require(ds == PARENT == a["parent_dataset_id"], "parent dataset mismatch")
    require(len(old_nodes) == 3692 and len(old_edges) == 4501, "unexpected pilot size")
    require(a["corpus_sha256"] == fusion_audit["corpus_sha256"] == digest(g), "corpus hash mismatch")
    require(a["status"] == "embedded_verified" and a["normalized"] is True
            and a["truncated_chunks"] == 0 and a["dimension"] == 1024
            and a["model"] == MODEL, "embedding audit failed")
    require(a["model_files_sha256"]["pytorch_model.bin"] == WEIGHTS
            and a["revision"] == "local_sha256_" + digest(a["model_files_sha256"]),
            "model identity mismatch")
    require(sha_file(ep) == a["file_sha256"], "embedding file hash mismatch")
    rows = [json.loads(l) for l in ep.read_text(encoding="utf-8-sig").splitlines() if l.strip()]
    docs = {d["paper_id"]: d for d in g["documents"]}
    inputs = {r["paper_id"]: r for r in a["inputs"]}
    require(len(rows) == a["chunks"] == 399 and len(docs) == len(inputs) == a["papers"] == 15
            and set(docs) == set(inputs), "pilot coverage mismatch")
    source_map = {s["source_id"]: s for s in g["sources"]}
    md = {s["paper_id"]: s for s in g["sources"] if s["source_type"] == "markdown"}
    require(set(md) == set(docs), "missing markdown source")
    lexical = "lexical_v1_" + digest({"parent": ds, "file_sha256": a["file_sha256"],
                                     "method": "exact_span_excerpt_v1"})[:16]
    by = collections.defaultdict(list)
    ids, vectors, norms = set(), set(), []
    for r in rows:
        pid, cid, text, meta, v = (r["paper_id"], r["chunk_id"], r["text"],
                                  r["source_metadata"], r["embedding"])
        require(pid in docs and cid not in ids and isinstance(cid, str), "bad chunk identity")
        ids.add(cid)
        require(r["parent_dataset_id"] == ds and r["embedding_model_name"] == MODEL
                and r["embedding_model_revision"] == a["revision"]
                and r["embedding_dimension"] == 1024, "row model/dataset mismatch")
        require(r["source_file"] == inputs[pid]["file"]
                and r["source_file_sha256"] == inputs[pid]["sha256"], "source input mismatch")
        require(meta["document_id"] == pid and meta["chunk_id"] == cid
                and meta["source_md"] == md[pid]["path"], "source metadata mismatch")
        require(isinstance(text, str) and text.strip() and meta["char_count"] == len(text)
                and hashlib.sha256(text.encode("utf-8")).hexdigest() == r["text_sha256"],
                "text hash/length mismatch")
        require(type(r["token_count"]) is int and 0 < r["token_count"] <= a["max_seq_length"],
                "bad token count")
        require(isinstance(v, list) and len(v) == 1024
                and all(type(x) in (int, float) and math.isfinite(x) for x in v),
                "invalid vector")
        norm = math.sqrt(math.fsum(x*x for x in v))
        require(abs(norm-1) <= 1e-5 and tuple(v) not in vectors, "bad norm or duplicate vector")
        norms.append(norm)
        vectors.add(tuple(v))
        spans = meta["source_spans"]
        require(spans and all(isinstance(s, list) and len(s) == 2 and
                all(type(x) is int for x in s) and 0 <= s[0] < s[1] for s in spans),
                "invalid source spans")
        by[pid].append(r)
    require(max(r["token_count"] for r in rows) == a["max_observed_tokens"], "max token mismatch")
    require(set(by) == set(docs), "missing paper")
    for pid, rr in by.items():
        rr.sort(key=lambda r: r["chunk_order"])
        require([r["chunk_order"] for r in rr] == list(range(len(rr)))
                and len(rr) == inputs[pid]["count"], "chunk order/count mismatch")
        require(max(len(r["text"]) for r in rr) == inputs[pid]["max_chars"], "chunk max_chars mismatch")
        # On the user's machine, verify retained original input files when available.
        ip = root / inputs[pid]["file"]
        if ip.is_file():
            require(sha_file(ip) == inputs[pid]["sha256"], "original chunk input changed: " + pid)
            raw_lines = ip.read_text(encoding="utf-8-sig").splitlines()
            for r in rr:
                raw = json.loads(raw_lines[r["source_line"]-1])
                require(raw["text"] == r["text"] and
                        {k:v for k,v in raw.items() if k != "text"} == r["source_metadata"],
                        "original chunk row mismatch: " + r["chunk_id"])
    verified_input_files = sum((root / x["file"]).is_file() for x in inputs.values())
    def uid(cid): return lexical + "::" + cid
    def old_uid(i): return ds + "::" + i
    nodes, edges = [], []
    def add_edge(typ, f, t, pid, extra=None):
        props = {"dataset_id": lexical, "parent_dataset_id": ds, "paper_id": pid,
                 "edge_uid": lexical + "::e" + str(len(edges)).zfill(7)}
        props.update(extra or {})
        edges.append({"type":typ, "from_uid":f, "to_uid":t, "props":props})
    for pid, rr in sorted(by.items()):
        for i,r in enumerate(rr):
            cid = r["chunk_id"]
            props = {k:v for k,v in r.items() if k != "source_metadata"}
            props["embedding"] = [float(v) for v in props["embedding"]]
            props.update(uid=uid(cid), id=cid, index=r["chunk_order"], dataset_id=lexical,
                         source_metadata_json=compact(r["source_metadata"]),
                         source_md=r["source_metadata"]["source_md"],
                         source_md_sha256=md[pid]["sha256"],
                         source_spans_json=compact(r["source_metadata"]["source_spans"]),
                         section=r["source_metadata"]["section"],
                         section_type=r["source_metadata"]["section_type"])
            require(all(base.native(v) for v in props.values()), "non-native chunk property")
            nodes.append(props)
            add_edge("FROM_DOCUMENT", uid(cid), old_uid(docs[pid]["index"]), pid)
            if i+1 < len(rr):
                add_edge("NEXT_CHUNK", uid(cid), uid(rr[i+1]["chunk_id"]), pid)
    unmatched, visual, match_counts = [], [], collections.Counter()
    for e in g["nodes"]:
        if e["type"] != "原文证据": continue
        s, loc = source_map[e["source"]], e["locator"]
        pid = s["paper_id"]
        if s["source_type"] != "markdown":
            visual.append({"index":e["index"],"paper_id":pid,"source_type":s["source_type"]})
            continue
        lo, hi = loc["start_char"], loc["end_char"]
        hits = [r for r in by[pid] if r["source_metadata"]["source_md"] == s["path"]
                and any(x <= lo < hi <= y for x,y in r["source_metadata"]["source_spans"])
                and isinstance(e["excerpt"], str) and e["excerpt"]
                and e["excerpt"] in r["text"]]
        if len(hits) != 1:
            unmatched.append({"index":e["index"], "paper_id":pid, "matches":len(hits)})
            continue
        c = uid(hits[0]["chunk_id"])
        add_edge("CONTAINS_EVIDENCE", c, old_uid(e["index"]), pid,
                 {"match_method":"exact_span_and_excerpt", "source_id":e["source"],
                  "start_char":lo, "end_char":hi})
        match_counts[c] += 1
    counts = dict(collections.Counter(e["type"] for e in edges))
    require(counts == {"FROM_DOCUMENT":399,"NEXT_CHUNK":384,"CONTAINS_EVIDENCE":1270}
            and len(visual) == 355 and not unmatched, "evidence mapping differs from verified pilot")
    require(len(match_counts) == 154, "evidence-bearing chunk count mismatch")
    audit = {"parent_dataset_id":ds, "lexical_dataset_id":lexical,
             "corpus_sha256":a["corpus_sha256"], "embedding_file_sha256":a["file_sha256"],
             "model":MODEL, "model_revision":a["revision"], "dimension":1024,
             "original_nodes":len(old_nodes),"original_edges":len(old_edges),
             "papers":len(docs),"chunks":len(nodes),"new_edges":len(edges),"edge_counts":counts,
             "linked_markdown_evidence":1270, "unmatched_markdown_evidence":unmatched,
             "non_markdown_evidence":dict(collections.Counter(x["source_type"] for x in visual)),
             "non_markdown_evidence_indices":visual,
             "evidence_bearing_chunks":len(match_counts),
             "original_chunk_files_verified":verified_input_files,
             "vector_norm_range":[min(norms),max(norms)]}
    print("PARENT:",ds, "\nLEXICAL:",lexical, flush=True)
    print("OFFLINE PREFLIGHT PASS:",compact({k:v for k,v in audit.items()
          if k != "non_markdown_evidence_indices"}), flush=True)
    if verified_input_files < 15:
        print("NOTE: original input files unavailable in this location for some papers; "
              "embedded text and source metadata were checked against the audit.", flush=True)
    return ds, lexical, old_nodes, old_edges, nodes, edges, audit, a

def read_lexical(tx, lexical):
    ns = [{"labels":r["labels"],"props":r["props"]} for r in tx.run(
        "MATCH (n:PolyLitKG_PilotChunk) RETURN labels(n) AS labels, properties(n) AS props")]
    es = [{"from_uid":r["f"],"to_uid":r["t"],"type":r["typ"],"props":r["props"]}
          for r in tx.run(
        "MATCH (a)-[r]->(b) WHERE a:PolyLitKG_PilotChunk OR b:PolyLitKG_PilotChunk "
        "OR r.dataset_id=$ds RETURN a.uid AS f,b.uid AS t,type(r) AS typ,properties(r) AS props",
        ds=lexical)]
    return ns, es

def verify_lexical(tx, lexical, nodes, edges):
    ns, es = read_lexical(tx, lexical)
    want_n = {n["uid"]:n for n in nodes}
    got_n = {n["props"]["uid"]:n for n in ns}
    want_e = {e["props"]["edge_uid"]:e for e in edges}
    got_e = {e["props"]["edge_uid"]:e for e in es}
    require(len(ns)==len(got_n)==len(want_n) and set(got_n)==set(want_n),
            "lexical node IDs/count mismatch or mixed index scope")
    require(len(es)==len(got_e)==len(want_e) and set(got_e)==set(want_e),
            "lexical relationship IDs/count mismatch")
    for k,n in want_n.items():
        require(set(got_n[k]["labels"])=={LABEL,"Chunk"} and got_n[k]["props"]==n,
                "chunk payload/labels mismatch: "+k)
    for k,e in want_e.items():
        require(got_e[k]==e, "lexical relationship mismatch: "+k)
    return {"chunks":len(ns),"new_edges":len(es),"all_lexical_properties_verified":True}

def check_graph(tx, ds, lexical, old_nodes, old_edges, nodes, edges):
    base.verify_transaction(tx,ds,old_nodes,old_edges)
    return {**verify_lexical(tx,lexical,nodes,edges),"original_graph_unchanged":True}

def write_graph(tx, ds, lexical, old_nodes, old_edges, nodes, edges):
    base.verify_transaction(tx,ds,old_nodes,old_edges)
    ns, es = read_lexical(tx,lexical)
    if ns or es:
        return {"graph_status":"already_imported",
                **check_graph(tx,ds,lexical,old_nodes,old_edges,nodes,edges)}
    for batch in base.chunks(nodes,20):
        r=tx.run("UNWIND $rows AS row CREATE (n:PolyLitKG_PilotChunk:Chunk) "
                 "SET n = row RETURN count(n) AS n", rows=batch).single()
        require(r["n"]==len(batch),"chunk creation count mismatch")
    for typ in TYPES:
        group=[r for r in edges if r["type"]==typ]
        # The source is always a new Chunk; target label is fixed per relationship.
        target="PolyLitKG_PilotChunk" if typ=="NEXT_CHUNK" else "PolyLitKG_Pilot"
        if typ=="FROM_DOCUMENT": target+=":`文献`"
        if typ=="CONTAINS_EVIDENCE": target+=":`原文证据`"
        q=("UNWIND $rows AS row MATCH (a:PolyLitKG_PilotChunk {uid:row.from_uid}) "
           f"MATCH (b:{target} {{uid:row.to_uid}}) "
           f"CREATE (a)-[r:{typ}]->(b) SET r=row.props RETURN count(r) AS n")
        for batch in base.chunks(group,250):
            require(tx.run(q,rows=batch).single()["n"]==len(batch),
                    "relationship creation count mismatch: "+typ)
    return {"graph_status":"created",
            **check_graph(tx,ds,lexical,old_nodes,old_edges,nodes,edges)}

def index_record(session):
    return session.run(
        "SHOW INDEXES YIELD name,type,state,labelsOrTypes,properties,options "
        "WHERE name=$name RETURN name,type,state,labelsOrTypes,properties,options",
        name=INDEX).single()

def validate_index(r):
    require(r is not None,"vector index missing")
    cfg=r["options"]["indexConfig"]
    require(r["type"]=="VECTOR" and r["labelsOrTypes"]==[LABEL]
            and r["properties"]==["embedding"] and cfg["vector.dimensions"]==1024
            and cfg["vector.similarity_function"].lower()=="cosine",
            "existing index is not the expected 1024-dimensional cosine index")

def ensure_index(session):
    session.run(
        "CREATE VECTOR INDEX polylitkg_pilot_chunk_embedding IF NOT EXISTS "
        "FOR (n:PolyLitKG_PilotChunk) ON (n.embedding) "
        "OPTIONS {indexConfig: {`vector.dimensions`: 1024, "
        "`vector.similarity_function`: 'cosine'}}").consume()
    deadline=time.monotonic()+180
    while True:
        r=index_record(session)
        if r is not None:
            validate_index(r)
            if r["state"]=="ONLINE": return
            require(r["state"]!="FAILED","vector index failed")
        require(time.monotonic()<deadline,"index not ONLINE; inspect SHOW VECTOR INDEXES, then --check")
        time.sleep(1)

def search(session, vec, k):
    return [r.data() for r in session.run(
        "CALL db.index.vector.queryNodes($idx,$k,$vec) YIELD node,score "
        "RETURN node.uid AS uid,node.chunk_id AS chunk_id,node.paper_id AS paper_id,"
        "node.section AS section,score,node.text AS text ORDER BY score DESC",
        idx=INDEX,k=k,vec=vec)]

def linked(session, uid, ds, lexical):
    r=session.run(
        "MATCH (c:PolyLitKG_PilotChunk {uid:$uid}) "
        "OPTIONAL MATCH (c)-[r:CONTAINS_EVIDENCE]->(e:PolyLitKG_Pilot:`原文证据`) "
        "WHERE r.dataset_id=$lexical "
        "OPTIONAL MATCH (e)-[s:`支持`]->(n:PolyLitKG_Pilot) "
        "WHERE s.dataset_id=$ds AND s.paper_id=c.paper_id "
        "RETURN count(DISTINCT e) AS evidence_count,count(DISTINCT n) AS scientific_nodes,"
        "collect(DISTINCT n.name)[0..8] AS node_names,"
        "collect(DISTINCT e.excerpt)[0..3] AS evidence_examples",
        uid=uid,ds=ds,lexical=lexical).single()
    return r.data()

def smoke_test(session, ds, lexical, nodes, edges):
    counts=collections.Counter(e["from_uid"] for e in edges if e["type"]=="CONTAINS_EVIDENCE")
    chosen=[]; papers=set()
    for n in sorted(nodes,key=lambda n:(-counts[n["uid"]],n["uid"])):
        if n["paper_id"] not in papers and counts[n["uid"]]:
            chosen.append(n); papers.add(n["paper_id"])
        if len(chosen)==3: break
    require(len(chosen)==3,"not enough evidence-bearing query samples")
    tests=[]
    for n in chosen:
        hits=search(session,n["embedding"],5)
        require(hits and all(h["uid"].startswith(lexical+"::") for h in hits),"vector index scope mismatch")
        match=[(i+1,h["score"]) for i,h in enumerate(hits) if h["uid"]==n["uid"]]
        require(match and match[0][1]>=0.999,"self-retrieval failed: "+n["chunk_id"])
        info=linked(session,n["uid"],ds,lexical)
        require(info["evidence_count"]==counts[n["uid"]] and info["scientific_nodes"]>0,
                "chunk-to-scientific-node traversal failed")
        tests.append({"chunk_id":n["chunk_id"],"self_rank":match[0][0],"self_score":match[0][1],
                      "evidence_count":info["evidence_count"],"scientific_nodes":info["scientific_nodes"]})
    return tests

def encode_query(text, model_dir, audit):
    # Use exactly the same local model snapshot, not a new remote model.
    for name, expected in audit["model_files_sha256"].items():
        p=model_dir/name
        require(p.is_file() and sha_file(p)==expected,"query model file mismatch: "+name)
    from sentence_transformers import SentenceTransformer
    model=SentenceTransformer(str(model_dir.resolve()),device="cpu",
                              trust_remote_code=False,local_files_only=True,
                              model_kwargs={"use_safetensors":False})
    tokens=len(model.tokenizer(text,add_special_tokens=True,truncation=False,
                               verbose=False)["input_ids"])
    require(0<tokens<=min(audit["max_seq_length"],int(model.max_seq_length)),
            "query exceeds model limit")
    v=model.encode([text],normalize_embeddings=True,convert_to_numpy=True,
                   show_progress_bar=False)[0].tolist()
    require(len(v)==1024 and all(math.isfinite(x) for x in v),"invalid query vector")
    return v

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",type=Path,default=Path("."))
    p.add_argument("--uri",default="bolt://127.0.0.1:7687")
    p.add_argument("--database",default="neo4j")
    p.add_argument("--user",default="neo4j")
    p.add_argument("--model-dir",type=Path,default=Path("models/bge-m3"))
    p.add_argument("--top-k",type=int,default=5)
    mode=p.add_mutually_exclusive_group()
    mode.add_argument("--execute",action="store_true")
    mode.add_argument("--check",action="store_true")
    mode.add_argument("--query")
    args=p.parse_args()
    ds,lexical,old_nodes,old_edges,nodes,edges,audit,embedding_audit=prepare(args.root)
    if not (args.execute or args.check or args.query is not None):
        print("DRY RUN: no Neo4j connection or writes"); return 0
    require(1<=args.top_k<=399,"top-k out of range")
    from neo4j import GraphDatabase
    pw=os.environ.get("NEO4J_PASSWORD") or getpass.getpass("Neo4j password (hidden): ")
    with GraphDatabase.driver(args.uri,auth=(args.user,pw)) as driver:
        driver.verify_connectivity()
        with driver.session(database=args.database) as s:
            graph_args=(ds,lexical,old_nodes,old_edges,nodes,edges)
            if args.execute:
                # First verify original database and any existing lexical data.
                s.execute_read(base.verify_transaction,ds,old_nodes,old_edges)
                ns,es=s.execute_read(read_lexical,lexical)
                if ns or es: s.execute_read(verify_lexical,lexical,nodes,edges)
                pre=index_record(s)
                if pre is not None: validate_index(pre)
                s.run("CREATE CONSTRAINT polylitkg_pilot_chunk_uid IF NOT EXISTS "
                      "FOR (n:PolyLitKG_PilotChunk) REQUIRE n.uid IS UNIQUE").consume()
                graph_result=s.execute_write(write_graph,*graph_args)
                print("LEXICAL GRAPH VERIFIED:",compact(graph_result),flush=True)
                # Schema/index creation is a separate operation after graph commit.
                ensure_index(s)
            else:
                graph_result=s.execute_read(check_graph,*graph_args)
                r=index_record(s); validate_index(r)
                require(r["state"]=="ONLINE","vector index not ONLINE")
            print("VECTOR INDEX ONLINE:",INDEX,flush=True)
            tests=smoke_test(s,ds,lexical,nodes,edges)
            print("VECTOR SMOKE TEST PASS:",compact(tests),flush=True)
            if args.query is not None:
                require(args.query.strip(),"empty query")
                model_dir=args.model_dir if args.model_dir.is_absolute() else args.root/args.model_dir
                vec=encode_query(args.query,model_dir,embedding_audit)
                for rank,h in enumerate(search(s,vec,args.top_k),1):
                    info=linked(s,h["uid"],ds,lexical)
                    print(json.dumps({"rank":rank,**h,**info},ensure_ascii=False,allow_nan=False))
                return 0
            receipt={**audit,**graph_result,"status":"lexical_verified",
                     "database":args.database,"index":INDEX,"index_state":"ONLINE",
                     "vector_smoke_tests":tests,
                     "expected_combined_nodes":len(old_nodes)+len(nodes),
                     "expected_combined_edges":len(old_edges)+len(edges),
                     "verified_at":datetime.datetime.now(datetime.timezone.utc).isoformat()}
            print("LEXICAL VERIFIED:",compact({k:v for k,v in receipt.items()
                   if k!="non_markdown_evidence_indices"}),flush=True)
            if args.execute:
                out=args.root/"outputs/chunk_embedding_pilot_v1/lexical_import_audit.json"
                base.write_atomic(out,receipt)
                print("RECEIPT:",out,flush=True)
    return 0

if __name__=="__main__":
    try: sys.exit(main())
    except Exception as e:
        print("ERROR:",type(e).__name__,str(e),file=sys.stderr)
        sys.exit(2)
