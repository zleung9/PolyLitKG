#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""PolyLitKG pilot corpus fusion v1.0.
No LLM calls. Original paper V7-Lite JSON remains unchanged. The output is a
corpus projection, with separate provenance and audit, not a new paper schema.
The explicit concept rules were reviewed against the supplied 15-paper pilot.
"""
from __future__ import annotations
import argparse, collections, copy, hashlib, json, re, sys, time, unicodedata, zipfile
from pathlib import Path

VERSION="pilot-fusion-v1.0"
PAPERS="002 012 022 099 119 122 127 132 144 151 204 248 267 313 314".split()
RULES=[
 ("材料概念","material","PVDF-HFP",["PVDF-HFP","PVdF-HFP","P(VDF-HFP)","P(VdF-HFP)","poly(vinylidene fluoride-co-hexafluoro propylene) (PVDF-HFP)","poly(vinylidene fluoride-co-hexafluoropropylene) (PVDF-HFP)"]),
 ("材料概念","material","PVDF",["PVDF","PVdF","polyvinylidene fluoride (PVDF)"]),
 ("材料概念","material","PVAc",["PVAc"]),
 ("化学物质","chemical","LiTFSI",["LiTFSI","Lithium bis-(trifluoromethanesulfonyl) imide salt (LiTFSI)"]),
 ("化学物质","chemical","DMF",["DMF","N,N-dimethylformamide (DMF)"]),
 ("化学物质","chemical","NMP",["NMP","N-methylpyrrolidone (NMP)"]),
 ("化学物质","chemical","Succinonitrile",["SN","Succinonitrile"]),
]
REF_FIELDS=("subject_entity_refs","component_entity_refs","target_entity_refs","output_entity_refs")
CATS={"property":"scientific_property","method":"characterization_method","action":"preparation_action",
      "material_class":"material_class","sample_class":"sample_class","role":"component_role"}

def require(ok,msg):
    if not ok:raise ValueError(msg)
def compact(x):return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False)
def digest(x):return hashlib.sha256(compact(x).encode("utf8")).hexdigest()
def norm(s):return " ".join(unicodedata.normalize("NFKC",s).casefold().split())
def namekey(s):return " ".join(unicodedata.normalize("NFC",s).split())
def unique(xs):return list(dict.fromkeys(xs))
def write(path,x):path.write_text(json.dumps(x,ensure_ascii=False,indent=2,allow_nan=False),encoding="utf8")

def load_inputs(archive):
    gs={};audits={};reviews={};registry=None
    with zipfile.ZipFile(archive) as z:
        for n in z.namelist():
            name=n.replace("\\","/")
            m=re.search(r"(?:^|/)polymer_fluorinated_(\d{3})/(paper_kg|paper_kg_review|extraction_audit)\.json$",name)
            if m:
                p,kind=m.groups();dst={"paper_kg":gs,"paper_kg_review":reviews,"extraction_audit":audits}[kind]
                require(p not in dst,"duplicate input: "+name);dst[p]=json.loads(z.read(n))
            elif name.split("/")[-1]=="controlled_vocabularies.json":
                require(registry is None,"multiple vocabularies");registry=json.loads(z.read(n))
    require(set(gs)==set(audits)==set(reviews)==set(PAPERS),"expected all 15 complete pilot triplets")
    require(registry is not None and registry.get("format")=="polylitkg-controlled-vocabulary-1","registry absent or invalid")
    return gs,audits,reviews,registry

def classification_fields(obj):
    if obj.get("type")=="应用场景" and isinstance(obj.get("name"),str) and obj["name"].strip():
        yield "name","application_area",obj["name"]
    if obj.get("event_class")=="figure_observation" and isinstance(obj.get("name"),str) and obj["name"].strip():
        yield "name","scientific_property",obj["name"]
    for f,cat in CATS.items():
        if isinstance(obj.get(f),str) and obj[f].strip():yield f,cat,obj[f]
    for i,c in enumerate(obj.get("conditions",[])):
        if isinstance(c,dict) and isinstance(c.get("name"),str) and c["name"].strip():
            yield f"conditions/{i}/name","condition_type",c["name"]

def field_references(obj):
    for f in REF_FIELDS:
        for i in obj.get(f,[]):yield i
    for row in obj.get("ratio_rows",[]):
        for f in ("subject_entity_refs","component_entity_refs"):
            for i in row.get(f,[]):yield i

def validate_paper(g,a,r,p,registry_ids):
    doc=g["document"];pid="polymer_fluorinated_"+p
    require(g["schema_version"]=="V7-Lite" and doc["paper_id"]==pid,"paper/schema mismatch "+p)
    require(a["document_id"]==pid and r["paper_id"]==pid,"audit/review mismatch "+p)
    require(digest(g)==a["final_graph_audit"]["graph_sha256"],"graph hash mismatch "+p)
    require(r["verification_summary"]["graph_structure"]=="passed","structure not passed "+p)
    by={n["index"]:n for n in g["nodes"]}
    require(len(by)==len(g["nodes"]) and doc["index"] not in by,"duplicate node ID "+p)
    by[doc["index"]]=doc
    source_ids={s["source_id"] for s in g["sources"]}
    require(len(source_ids)==len(g["sources"]),"duplicate source ID "+p)
    for n in g["nodes"]:
        require(all(i in by for i in field_references(n)),"dangling node reference "+n["index"])
        if n["type"]=="原文证据":require(n["source"] in source_ids,"unresolved source "+n["index"])
    seen=set()
    for e in g["edges"]:
        require(e["from_index"] in by and e["to_index"] in by,"dangling edge "+p)
        k=compact({k:v for k,v in e.items() if k!="evidence_refs"})
        require(k not in seen,"duplicate semantic edge "+p);seen.add(k)
        if e["type"]=="支持":
            require(by[e["from_index"]].get("type")=="原文证据","bad evidence edge "+p)
        else:
            require(e.get("evidence_refs") and all(by.get(i,{}).get("type")=="原文证据" for i in e["evidence_refs"]),"bad edge evidence "+p)
    for obj in g["nodes"]+g["edges"]:
        require(set(obj.get("classification_refs",{}).values())<=registry_ids,"unknown class ID "+p)
    return by

def remap_refs(obj,mapping):
    def patch(o,fields):
        for f in fields:
            if f not in o:continue
            vals=[mapping[x] for x in o[f]]
            if f=="component_entity_refs":
                require(len(set(vals))==len(set(o[f])),"fusion collapses distinct ordered recipe components")
                o[f]=vals
            else:o[f]=unique(vals)
    patch(obj,REF_FIELDS)
    for row in obj.get("ratio_rows",[]):patch(row,("subject_entity_refs","component_entity_refs"))


def science_components(nodes,edges):
    ids={n["index"] for n in nodes if n.get("type") not in {"原文证据","文献"}}
    adj={i:set() for i in ids}
    for e in edges:
        a,b=e["from_index"],e["to_index"]
        if a in ids and b in ids:adj[a].add(b);adj[b].add(a)
    sizes=[]
    while adj:
        stack=[next(iter(adj))];size=0
        while stack:
            i=stack.pop()
            if i not in adj:continue
            stack.extend(adj.pop(i));size+=1
        sizes.append(size)
    return {"components":len(sizes),"largest_component":max(sizes,default=0),
            "scientifically_isolated_nodes":sum(s==1 for s in sizes)}
def material_paths(corpus,provenance,applied):
    by={n["index"]:n for n in corpus["nodes"]}
    adj=collections.defaultdict(list)
    for i,(e,o) in enumerate(zip(corpus["edges"],provenance["edge_origins"])):
        adj[e["from_index"]].append((e,o["paper_id"],i))
    stats=[]
    for group in applied:
        root=group["canonical_index"];paths=[]
        for e,p,i in adj[root]:
            if e["type"]!="投入" or by[e["to_index"]]["type"]!="制备事件":continue
            for e2,p2,j in adj[e["to_index"]]:
                if e2["type"]!="生成" or p!=p2 or by[e2["to_index"]]["type"]!="实验样品":continue
                for e3,p3,k in adj[e2["to_index"]]:
                    if e3["type"]!="具有性能" or p!=p3 or by[e3["to_index"]]["type"]!="性能结果":continue
                    paths.append({"paper_id":p,"node_indices":[root,e["to_index"],e2["to_index"],e3["to_index"]],
                                  "edge_ordinals":[i,j,k]})
        stats.append({"name":group["canonical_name"],"canonical_index":root,
                      "direct_outgoing_science_papers":sorted({p for e,p,i in adj[root] if e["type"]!="支持"}),
                      "three_hop_paths":len(paths),"three_hop_papers":sorted({p["paper_id"] for p in paths}),
                      "path_records":paths})
    return stats

def fusion(gs,audits,reviews,registry):
    started=time.monotonic()
    registry_ids=set();lookup=collections.defaultdict(set)
    for cat,terms in registry["categories"].items():
        for t in terms:
            require(t["id"] not in registry_ids,"duplicate registry ID")
            registry_ids.add(t["id"])
            for n in [t["name"]]+t["aliases"]:lookup[(cat,norm(n))].add(t["id"])
    orig={};paper_of={};source_maps={};support=collections.defaultdict(list)
    for p in PAPERS:
        g=gs[p];by=validate_paper(g,audits[p],reviews[p],p,registry_ids);pid=g["document"]["paper_id"]
        require(not(set(by)&set(orig)),"cross-paper node ID collision")
        orig.update(by);paper_of.update({i:pid for i in by})
        source_maps[pid]={s["source_id"]:pid+"::"+s["source_id"] for s in g["sources"]}
        for e in g["edges"]:
            if e["type"]=="支持":support[e["to_index"]].append(e["from_index"])
    mapping={i:i for i in orig}
    applied=[];excluded=[];canonical_groups={}
    # Concept-level equality only. Experimental/physical entities never enter
    # these rules. Preserve differing formula, grade-specific fields, or
    # intermediate entity classes rather than force a merge.
    ignore={"index","name","aliases","source_fact_ids","identity_scope"}
    for typ,cls,canonical,variants in RULES:
        hits=[i for i,n in orig.items() if n.get("type")==typ and namekey(n.get("name","")) in set(map(namekey,variants))]
        ids=[]
        for i in sorted(hits):
            n=orig[i]
            if n.get("entity_class")!=cls or n.get("identity_scope") not in {"paper","local"} or not support[i]:
                excluded.append({"index":i,"name":n["name"],"reason":"entity class/scope or evidence not eligible"});continue
            ids.append(i)
        if len({paper_of[i] for i in ids})<2:continue
        # Same scientific fields apart from name, aliases, lineage and scope.
        if len({compact({k:v for k,v in orig[i].items() if k not in ignore}) for i in ids})!=1:
            excluded.append({"name":canonical,"indices":ids,"reason":"different scientific metadata"});continue
        keep=min(ids,key=lambda i:(orig[i]["identity_scope"]!="paper",orig[i]["name"]!=canonical,i))
        trial=dict(mapping);trial.update({i:keep for i in ids})
        # Refuse any new self-loop or collision in ordered component slots.
        try:
            for g in gs.values():
                for n in g["nodes"]:remap_refs(copy.deepcopy(n),trial)
                for e in g["edges"]:
                    require(e["from_index"]==e["to_index"] or trial[e["from_index"]]!=trial[e["to_index"]],"new self-loop")
        except ValueError as ex:
            excluded.append({"name":canonical,"indices":ids,"reason":str(ex)});continue
        mapping=trial
        canonical_groups[keep]=(canonical,ids)
        applied.append({"canonical_index":keep,"canonical_name":canonical,"type":typ,
                        "original_nodes":len(ids),"paper_ids":sorted({paper_of[i] for i in ids}),
                        "original_indices":ids,"evidence_indices":sorted({e for i in ids for e in support[i]}),
                        "policy":"concept identity, not physical sample or grade identity"})
    # Record all residual cross-paper same-name groups and cross-type names.
    residual=collections.defaultdict(list);name_types=collections.defaultdict(set)
    for i,n in orig.items():
        if n.get("type") in {"材料概念","化学物质"}:
            k=namekey(n["name"]);residual[(n["type"],k)].append(i);name_types[k].add(n["type"])
    pending=[]
    special={"LLZTO":"012 and 022 evidence contains distinct Ta/Zr stoichiometry; do not collapse compositions.",
             "LATP":"122 and 127 evidence contains different reported Al/Ti stoichiometry; keep separate.",
             "PVDF-HFP-SN":"Composite formulation identity not established.",
             "mixture":"Generic local mixture.","polymer solution":"Generic local solution."}
    for (typ,name),ids in sorted(residual.items()):
        if len({paper_of[i] for i in ids})>1 and len({mapping[i] for i in ids})>1:
            pending.append({"name":name,"type":typ,"indices":sorted(ids),"papers":sorted({paper_of[i] for i in ids}),
                            "reason":special.get(name,"No approved same-class concept rule for all occurrences.")})
    cross_type=[{"name":k,"types":sorted(v),"reason":"Different V7-Lite node types; no automatic cross-type merge."}
                for k,v in sorted(name_types.items()) if len(v)>1]
    # Backfill from final controlled registry. Existing IDs are never rewritten.
    backfills=[];mismatches=[];field_total=0;before_class=0;after_class=0
    def classify(obj,location):
        nonlocal field_total,before_class,after_class
        for path,cat,raw in classification_fields(obj):
            field_total+=1;old=obj.get("classification_refs",{}).get(path)
            matches=lookup.get((cat,norm(raw)),set())
            if old:
                before_class+=1;after_class+=1
                if matches!={old}:mismatches.append({"location":location,"path":path,"raw":raw,"old_id":old,"exact_matches":sorted(matches)})
            elif len(matches)==1:
                tid=next(iter(matches));obj.setdefault("classification_refs",{})[path]=tid
                after_class+=1;backfills.append({"location":location,"path":path,"raw":raw,"id":tid})
    node_origins=collections.defaultdict(list)
    for i in sorted(orig):node_origins[mapping[i]].append({"paper_id":paper_of[i],"original_index":i})
    nodes=[];documents=[];sources=[];edges=[];edge_origins=[]
    edge_index={}
    for p in PAPERS:
        g=gs[p];pid=g["document"]["paper_id"]
        documents.append(copy.deepcopy(g["document"]))
        for src in g["sources"]:
            x=copy.deepcopy(src);x["source_id"]=source_maps[pid][src["source_id"]];x["paper_id"]=pid;sources.append(x)
        for raw in g["nodes"]:
            i=raw["index"]
            if mapping[i]!=i:continue
            n=copy.deepcopy(raw)
            if i in canonical_groups:
                cname,ids=canonical_groups[i]
                n["name"]=cname
                n["aliases"]=sorted({x for j in ids for x in [orig[j]["name"]]+orig[j].get("aliases",[])})
                if any("source_fact_ids" in orig[j] for j in ids):
                    n["source_fact_ids"]=sorted({paper_of[j]+"::"+f for j in ids for f in orig[j].get("source_fact_ids",[])})
            elif "source_fact_ids" in n:
                n["source_fact_ids"]=[pid+"::"+f for f in n["source_fact_ids"]]
            if n["type"]=="原文证据":n["source"]=source_maps[pid][n["source"]]
            remap_refs(n,mapping)
            classify(n,{"node_index":i,"paper_id":pid});nodes.append(n)
        for ordinal,raw in enumerate(g["edges"]):
            e=copy.deepcopy(raw)
            e["from_index"]=mapping[e["from_index"]];e["to_index"]=mapping[e["to_index"]]
            if "evidence_refs" in e:e["evidence_refs"]=unique(mapping[i] for i in e["evidence_refs"])
            classify(e,{"paper_id":pid,"original_edge_ordinal":ordinal})
            k=(pid,compact({k:v for k,v in e.items() if k!="evidence_refs"}))
            if k in edge_index:
                j=edge_index[k]
                if "evidence_refs" in e or "evidence_refs" in edges[j]:
                    edges[j]["evidence_refs"]=sorted(set(edges[j].get("evidence_refs",[])+e.get("evidence_refs",[])))
                edge_origins[j]["original_edge_ordinals"].append(ordinal)
            else:
                edge_index[k]=len(edges);edges.append(e)
                edge_origins.append({"paper_id":pid,"original_edge_ordinals":[ordinal]})
    # Documents are kept separate, as in the source paper schema; importer
    # projects each original document as a 文献 node.
    corpus={"schema_version":"V7-Lite","artifact_type":"corpus_projection_v1",
            "documents":documents,"nodes":nodes,"edges":edges,"sources":sources}
    provenance={"version":VERSION,"node_map":mapping,"node_origins":dict(node_origins),
                "edge_origins":edge_origins,"source_maps":source_maps,
                "merged_original_nodes":{i:copy.deepcopy(orig[i]) for _,ids in canonical_groups.values() for i in ids}}
    # Global validation: every input node and edge is represented, only intended
    # references changed, evidence/experiment nodes never merged.
    by={n["index"]:n for n in nodes+documents};known=set(by)
    require(len(by)==len(nodes)+len(documents),"global duplicate ID")
    require(set(mapping)==set(orig) and set(mapping.values())==known,"node mapping coverage failure")
    source_by={s["source_id"]:s for s in sources}
    require(len(source_by)==len(sources),"global source collision")
    for n in nodes:
        require(all(i in known for i in field_references(n)),"bad global node reference")
        if n["type"]=="原文证据":
            raw=orig[n["index"]];pid=paper_of[n["index"]]
            require(n["excerpt"]==raw["excerpt"] and n["locator"]==raw["locator"],"evidence changed")
            require(n["source"]==source_maps[pid][raw["source"]] and source_by[n["source"]]["paper_id"]==pid,"source mismatch")
        if n["type"] not in {"材料概念","化学物质"}:require(mapping[n["index"]]==n["index"],"nonconcept merge")
    for i,n in orig.items():
        if n.get("type") not in {"材料概念","化学物质"}:
            require(mapping[i]==i,"nonconcept identity changed")
        if i not in provenance["merged_original_nodes"] and n.get("type")!="原文证据":
            expected=copy.deepcopy(n)
            if "source_fact_ids" in expected:expected["source_fact_ids"]=[paper_of[i]+"::"+f for f in expected["source_fact_ids"]]
            remap_refs(expected,mapping)
            require({k:v for k,v in expected.items() if k!="classification_refs"}=={k:v for k,v in by[i].items() if k!="classification_refs"},"unmerged node payload changed")
    edges_seen=collections.defaultdict(list)
    for e,o in zip(edges,edge_origins):
        require(e["from_index"] in known and e["to_index"] in known,"bad global edge")
        pid=o["paper_id"];p=pid[-3:]
        for i in (e["from_index"],e["to_index"]):
            require(pid in {x["paper_id"] for x in node_origins[i]},"edge crossed source paper")
        for i in e.get("evidence_refs",[]):
            require(by[i].get("type")=="原文证据" and paper_of[i]==pid,"edge evidence crossed paper")
        if e["type"]=="支持":require(by[e["from_index"]].get("type")=="原文证据" and paper_of[e["from_index"]]==pid,"support source wrong")
        for ord0 in o["original_edge_ordinals"]:
            raw=copy.deepcopy(gs[p]["edges"][ord0]);edges_seen[p].append(ord0)
            raw["from_index"]=mapping[raw["from_index"]];raw["to_index"]=mapping[raw["to_index"]]
            require({k:v for k,v in raw.items() if k not in {"evidence_refs","classification_refs"}}=={k:v for k,v in e.items() if k not in {"evidence_refs","classification_refs"}},"edge scientific payload changed")
            require(set(raw.get("evidence_refs",[]))<=set(e.get("evidence_refs",[])),"edge evidence lost")
    require(all(sorted(edges_seen[p])==list(range(len(gs[p]["edges"]))) for p in PAPERS),"original edge coverage failure")
    for o in nodes+edges:require(set(o.get("classification_refs",{}).values())<=registry_ids,"unregistered class ID")
    raw_nodes=len(orig);raw_edges=sum(len(g["edges"]) for g in gs.values())
    # Classification count computed independently on both corpora.
    def count_fields(objects):
        fields=[(o,path) for o in objects for path,_,_ in classification_fields(o)]
        return {"total_fields":len(fields),"classified_fields":sum(bool(o.get("classification_refs",{}).get(path)) for o,path in fields)}
    before=count_fields([o for g in gs.values() for o in g["nodes"]+g["edges"]])
    after=count_fields(nodes+edges)
    audit={"version":VERSION,"input_papers":PAPERS,"input_manifest":[{"paper_id":gs[p]["document"]["paper_id"],
            "extractor_version":gs[p]["extractor_version"],"graph_sha256":digest(gs[p])} for p in PAPERS],
           "registry_sha256":digest(registry),"corpus_sha256":digest(corpus),"provenance_sha256":digest(provenance),
           "counts":{"papers":len(documents),"input_nodes":raw_nodes,"output_nodes":len(by),"input_edges":raw_edges,"output_edges":len(edges),
                     "merged_groups":len(applied),"nodes_removed":raw_nodes-len(by),"edges_coalesced":raw_edges-len(edges),
                     "evidence_nodes":sum(n["type"]=="原文证据" for n in nodes),"source_records":len(sources)},
           "node_types":dict(collections.Counter([n["type"] for n in nodes]+["文献"]*len(documents))),
           "edge_types":dict(collections.Counter(e["type"] for e in edges)),
           "applied_groups":applied,"excluded_candidates":excluded,"unmerged_same_name_groups":pending,"cross_type_candidates":cross_type,
           "classification":{"before":before,"after":after,"new_exact_matches":backfills,"existing_mapping_disagreements":mismatches,
                             "policy":"only unique exact name/alias matches fill missing fields"},
           "checks":{"all_input_graph_hashes_verified":True,"all_original_nodes_mapped":True,"all_original_edges_traced":True,
                     "all_original_excerpts_and_locators_preserved":True,"no_dangling_references":True,
                     "no_cross_paper_sample_merge":True,"no_source_id_collision":True,"all_class_ids_registered":True},
           "limitations":["This is an explicit pilot concept policy, not general automatic chemical identity resolution.",
                          "A shared material concept is not an identical physical batch, molecular weight, composition or sample.",
                          "Candidate scientific facts remain unverified against complete papers; no accuracy/recall claims.",
                          "LATP and LLZTO are not merged because the supplied evidence contains stoichiometry differences.",
                          "V9.1 and V9.4 input versions are mixed. No LLM calls, no original paper graph writes."],
           "wall_s":round(time.monotonic()-started,4)}
    audit["connectivity"]={"before":science_components([n for g in gs.values() for n in g["nodes"]],[e for g in gs.values() for e in g["edges"]]),
                           "after":science_components(nodes,edges),
                           "definition":"Undirected connectivity on scientific nodes only; document/evidence nodes excluded."}
    audit["material_paths"]=material_paths(corpus,provenance,applied)
    return corpus,provenance,audit

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--archive",type=Path,default=Path("PolyLitKG_pilot_results.zip"))
    p.add_argument("--out",type=Path,default=Path("outputs/fusion_pilot_v1"))
    p.add_argument("--execute",action="store_true")
    a=p.parse_args()
    gs,au,rv,reg=load_inputs(a.archive)
    c,m,report=fusion(gs,au,rv,reg)
    print("COUNTS:",report["counts"])
    print("CLASSIFICATION:",report["classification"]["before"],"->",report["classification"]["after"])
    for g in report["applied_groups"]:print("MERGE",g["canonical_name"],g["original_nodes"],"nodes across",len(g["paper_ids"]),"papers")
    print("VALIDATION PASSED | NO LLM")
    if not a.execute:print("DRY RUN: no output writes");return 0
    require(not a.out.exists(),"output directory already exists; use another --out, originals preserved")
    a.out.mkdir(parents=True)
    for name,x in [("corpus_graph.json",c),("fusion_mapping.json",m),("fusion_audit.json",report),("controlled_vocabularies.json",reg)]:write(a.out/name,x)
    print("OUTPUT:",a.out,"| elapsed",report["wall_s"],"s")
    return 0

if __name__=="__main__":
    try:sys.exit(main())
    except (ValueError,OSError,KeyError,TypeError,zipfile.BadZipFile) as e:
        print("ERROR:",str(e),file=sys.stderr);sys.exit(2)
