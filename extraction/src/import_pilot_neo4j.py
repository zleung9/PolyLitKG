#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Import the verified PolyLitKG pilot corpus into a local Neo4j database.
Dry-run is default; --execute writes; --check checks a prior import read-only.
Never deletes data, never changes original graph JSON, never calls an LLM.
Scientific labels and relationship types are those of V7-Lite.
"""
from __future__ import annotations
import argparse, collections, datetime, getpass, hashlib, json, math, os, re, sys
from pathlib import Path

LABEL="PolyLitKG_Pilot"
NODE_TYPES={"文献","原文证据","表征事件","实验样品","性能结果","材料概念","制备事件","化学物质","混合物","材料应用机理","应用场景","化学反应机理"}
EDGE_TYPES={"支持","进行表征","记录样品","投入","具有性能","获得结果","生成","包含组分","解释","已用于"}
def require(ok,msg):
    if not ok:raise ValueError(msg)
def compact(x):return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False)
def digest(x):return hashlib.sha256(compact(x).encode("utf8")).hexdigest()
def read(p):return json.loads(p.read_text(encoding="utf-8-sig"))
def write_atomic(p,x):
    tmp=p.with_name(p.name+".tmp")
    tmp.write_text(json.dumps(x,ensure_ascii=False,indent=2,allow_nan=False),encoding="utf8");os.replace(tmp,p)
def chunks(xs,size=250):
    for i in range(0,len(xs),size):yield xs[i:i+size]
def native(v):
    if type(v) in (str,bool):return True
    if type(v)==int:return -(2**63)<=v<2**63
    if type(v)==float:return math.isfinite(v)
    if type(v)==list:
        return not v or (len({type(x) for x in v})==1 and all(type(x) in (str,bool,int,float) and native(x) for x in v))
    return False
def props_of(raw):
    out={}
    for k,v in raw.items():
        if v is None:continue
        key=k if native(v) else k+"_json"
        require(key not in out,"flatten property collision "+key)
        out[key]=v if native(v) else compact(v)
    out["payload_json"]=compact(raw)
    out["payload_sha256"]=digest(raw)
    return out
def attach_classifications(props,raw,terms):
    refs=raw.get("classification_refs",{})
    if not refs:return
    props["classification_ids"]=sorted(set(refs.values()))
    props["classification_names_json"]=compact({k:terms[v]["name"] for k,v in refs.items()})
    for fld in ("property","method","action","role","sample_class","name"):
        if fld in refs:
            props[fld+"_class_id"]=refs[fld]
            props[fld+"_class_name"]=terms[refs[fld]]["name"]
    cond=[v for k,v in refs.items() if k.startswith("conditions/")]
    if cond:props["condition_class_ids"]=sorted(set(cond))

def load_projection(directory):
    g=read(directory/"corpus_graph.json");m=read(directory/"fusion_mapping.json")
    a=read(directory/"fusion_audit.json");reg=read(directory/"controlled_vocabularies.json")
    require(g["schema_version"]=="V7-Lite" and g["artifact_type"]=="corpus_projection_v1","incorrect corpus format")
    require(digest(g)==a["corpus_sha256"] and digest(m)==a["provenance_sha256"] and digest(reg)==a["registry_sha256"],"corpus/provenance/registry hash mismatch")
    require(all(a["checks"].values()),"fusion validation not passed")
    require(len(g["documents"])==a["counts"]["papers"],"paper count mismatch")
    terms={t["id"]:t for ts in reg["categories"].values() for t in ts}
    require(len(terms)==sum(len(ts) for ts in reg["categories"].values()),"duplicate registry ID")
    sources={s["source_id"]:s for s in g["sources"]}
    require(len(sources)==len(g["sources"]),"duplicate source ID")
    ds="pilot_v1_"+digest({"graph":a["corpus_sha256"],"map":a["provenance_sha256"],"registry":a["registry_sha256"]})[:16]
    def uid(i):return ds+"::"+i
    nodes=[];edges=[];known={}
    for raw0 in g["documents"]+g["nodes"]:
        raw=dict(raw0)
        if "type" not in raw:raw["type"]="文献"
        typ=raw["type"];idx=raw["index"]
        require(typ in NODE_TYPES and idx not in known,"unknown node type or duplicate ID "+idx)
        require(set(raw.get("classification_refs",{}).values())<=set(terms),"unknown node class")
        org=m["node_origins"][idx]
        pids=sorted({o["paper_id"] for o in org})
        require(bool(pids),"missing node origin")
        require(all(m["node_map"].get(o["original_index"])==idx for o in org),"node origin mismatch")
        props=props_of(raw)
        props.update(uid=uid(idx),dataset_id=ds,paper_ids=pids,original_indices=[o["original_index"] for o in org],
                     is_shared_concept=(len(pids)>1))
        if len(pids)==1:props["paper_id"]=pids[0]
        else:require(typ in {"材料概念","化学物质"},"shared nonconcept node")
        if typ=="文献":props["name"]=raw.get("title") or raw["paper_id"]
        if typ=="原文证据":
            source=sources[raw["source"]]
            require(source["paper_id"] in pids,"evidence source outside paper")
            props["source_path"]=source["path"]
            props["source_sha256"]=source["sha256"]
            props["source_record_json"]=compact(source)
            for k in ("page","line","section","figure","panel","start_char","end_char","paragraph_id"):
                v=raw["locator"].get(k)
                if v is not None and native(v):props["locator_"+k]=v
        attach_classifications(props,raw,terms)
        require(all(native(v) for v in props.values()),"non-Neo4j property "+idx)
        row={"label":typ,"props":props};nodes.append(row);known[idx]=row
    require(set(known)==set(m["node_map"].values()),"node map coverage mismatch")
    require(len(g["edges"])==len(m["edge_origins"]),"edge origin count mismatch")
    for k,(raw,origin) in enumerate(zip(g["edges"],m["edge_origins"])):
        f,t,typ=raw["from_index"],raw["to_index"],raw["type"]
        require(typ in EDGE_TYPES and f in known and t in known,"invalid edge")
        pid=origin["paper_id"]
        require(pid in known[f]["props"]["paper_ids"] and pid in known[t]["props"]["paper_ids"],"edge provenance mismatch")
        require(all(i in known and known[i]["label"]=="原文证据" and pid in known[i]["props"]["paper_ids"] for i in raw.get("evidence_refs",[])),"edge evidence mismatch")
        if typ=="支持":require(known[f]["label"]=="原文证据","invalid support edge")
        else:require(bool(raw.get("evidence_refs")),"missing relation evidence")
        require(set(raw.get("classification_refs",{}).values())<=set(terms),"unknown edge class")
        props=props_of(raw)
        props.update(edge_uid=ds+"::e"+str(k).zfill(7),dataset_id=ds,paper_id=pid,
                     original_edge_ordinals=origin["original_edge_ordinals"])
        attach_classifications(props,raw,terms)
        require(all(native(v) for v in props.values()),"non-Neo4j edge property")
        edges.append({"type":typ,"from_uid":uid(f),"to_uid":uid(t),"props":props})
    require(len(nodes)==a["counts"]["output_nodes"] and len(edges)==a["counts"]["output_edges"],"projected counts mismatch")
    return ds,nodes,edges,a

# Labels and relationship types are whitelisted; data values always travel
# as query parameters. No APOC, no CSV server path, no dynamic code.
CONSTRAINT="CREATE CONSTRAINT polylitkg_pilot_uid IF NOT EXISTS FOR (n:PolyLitKG_Pilot) REQUIRE n.uid IS UNIQUE"
NODE_READ="MATCH (n:PolyLitKG_Pilot {dataset_id:$ds}) RETURN labels(n) AS labels, properties(n) AS props"
EDGE_READ="MATCH (a)-[r]->(b) WHERE r.dataset_id=$ds RETURN a.uid AS f,b.uid AS t,type(r) AS type,properties(r) AS props"

def existing(tx,ds):
    ns=[{"labels":r["labels"],"props":r["props"]} for r in tx.run(NODE_READ,ds=ds)]
    es=[{"from_uid":r["f"],"to_uid":r["t"],"type":r["type"],"props":r["props"]} for r in tx.run(EDGE_READ,ds=ds)]
    return ns,es
def verify_rows(actual_n,actual_e,nodes,edges):
    want_n={r["props"]["uid"]:r for r in nodes};want_e={r["props"]["edge_uid"]:r for r in edges}
    got_n={r["props"]["uid"]:r for r in actual_n};got_e={r["props"]["edge_uid"]:r for r in actual_e}
    require(len(got_n)==len(actual_n)==len(want_n) and set(got_n)==set(want_n),"database node IDs/count differ")
    require(len(got_e)==len(actual_e)==len(want_e) and set(got_e)==set(want_e),"database edge IDs/count differ")
    for k,r in want_n.items():
        got=got_n[k]
        require(set(got["labels"])=={LABEL,r["label"]} and got["props"]==r["props"],"node label/payload differs "+k)
    for k,r in want_e.items():require(got_e[k]==r,"edge type/endpoints/payload differs "+k)
    return {"nodes":len(nodes),"edges":len(edges),"verified_all_properties":True}

def verify_transaction(tx,ds,nodes,edges):
    return verify_rows(*existing(tx,ds),nodes,edges)

def import_transaction(tx,ds,nodes,edges):
    before_n,before_e=existing(tx,ds)
    if before_n or before_e:
        return {"status":"already_imported",**verify_rows(before_n,before_e,nodes,edges)}
    ng=collections.defaultdict(list);eg=collections.defaultdict(list)
    for r in nodes:ng[r["label"]].append(r)
    for r in edges:eg[r["type"]].append(r)
    for label,rows in sorted(ng.items()):
        require(label in NODE_TYPES,"invalid node label")
        q=f"UNWIND $rows AS row CREATE (n:PolyLitKG_Pilot:`{label}`) SET n = row.props RETURN count(n) AS n"
        for batch in chunks(rows):
            require(tx.run(q,rows=batch).single()["n"]==len(batch),"node batch creation count mismatch")
    for typ,rows in sorted(eg.items()):
        require(typ in EDGE_TYPES,"invalid relationship type")
        q=("UNWIND $rows AS row "
           "MATCH (a:PolyLitKG_Pilot {uid:row.from_uid}) "
           "MATCH (b:PolyLitKG_Pilot {uid:row.to_uid}) "
           f"CREATE (a)-[r:`{typ}`]->(b) SET r = row.props RETURN count(r) AS n")
        for batch in chunks(rows):
            require(tx.run(q,rows=batch).single()["n"]==len(batch),"edge batch creation count mismatch")
    # Verify all stored properties, labels and endpoints before transaction
    # commit. Any exception rolls back all graph data from this transaction.
    return {"status":"created",**verify_transaction(tx,ds,nodes,edges)}

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input",type=Path,default=Path("outputs/fusion_pilot_v1"))
    p.add_argument("--uri",default="bolt://127.0.0.1:7687")
    p.add_argument("--database",default="neo4j")
    p.add_argument("--user",default="neo4j")
    mode=p.add_mutually_exclusive_group();mode.add_argument("--execute",action="store_true");mode.add_argument("--check",action="store_true")
    a=p.parse_args()
    ds,nodes,edges,audit=load_projection(a.input)
    print("DATASET:",ds,"\nNODES:",len(nodes),"| EDGES:",len(edges),"| PAPERS:",audit["counts"]["papers"])
    print("LABELS:",dict(collections.Counter(r["label"] for r in nodes)))
    print("RELATIONSHIPS:",dict(collections.Counter(r["type"] for r in edges)))
    print("OFFLINE PREFLIGHT PASS: hashes, provenance, labels, properties, endpoint/evidence references")
    if not(a.execute or a.check):print("DRY RUN: no Neo4j connection or writes");return 0
    # Driver imported only for live use, allowing preflight without neo4j.
    from neo4j import GraphDatabase
    pw=os.environ.get("NEO4J_PASSWORD") or getpass.getpass("Neo4j password (hidden): ")
    with GraphDatabase.driver(a.uri,auth=(a.user,pw)) as driver:
        driver.verify_connectivity()
        with driver.session(database=a.database) as session:
            if a.execute:
                # One metadata uniqueness constraint, separate from graph data.
                session.run(CONSTRAINT).consume()
                result=session.execute_write(import_transaction,ds,nodes,edges)
            else:result={"status":"checked",**session.execute_read(verify_transaction,ds,nodes,edges)}
    result.update(dataset_id=ds,database=a.database,corpus_sha256=audit["corpus_sha256"],
                  verified_at=datetime.datetime.now(datetime.timezone.utc).isoformat())
    if a.execute:write_atomic(a.input/"neo4j_import_receipt.json",result)
    print("NEO4J VERIFIED:",compact(result))
    if a.execute:print("RECEIPT:",a.input/"neo4j_import_receipt.json")
    return 0
if __name__=="__main__":
    try:sys.exit(main())
    except Exception as e:
        # Do not print authentication secrets or connection strings with auth.
        print("ERROR:",type(e).__name__,str(e),file=sys.stderr);sys.exit(2)
