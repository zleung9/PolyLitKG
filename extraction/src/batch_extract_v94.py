#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""PolyLitKG V9.4 multi-paper pilot runner.
Default: read-only preflight. --execute starts real jobs. --auto-probe first
measures higher concurrency on synthetic tasks, then selects a safe observed
goodput level. Single-request-per-paper by default; no duplicate API key prompts.
Requires extract_v94_batch_worker.py and the existing project modules in src.
"""
from __future__ import annotations
import argparse, base64, concurrent.futures as cf, datetime as dt
import getpass, hashlib, json, os, random, re, shutil, signal, subprocess, sys, tempfile, time, uuid
from pathlib import Path
from urllib import request, error
from contextlib import contextmanager

DEFAULT_PAPERS="012 022 099 119 122 127 132 144 151 204 248 313 314".split()
VERSION="v94-batch-runner-1.0"
LEVELS=(3,6,9,13)
WORKER="extract_v94_batch_worker.py"

def compact(x):
    return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False)
def digest(x):
    return hashlib.sha256(compact(x).encode("utf-8")).hexdigest()
def read(path):
    return json.loads(Path(path).read_text(encoding="utf-8-sig"))
def atomic(path,obj):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    tmp=path.with_name(path.name+"."+uuid.uuid4().hex+".tmp")
    try:
        tmp.write_text(json.dumps(obj,ensure_ascii=False,indent=2,allow_nan=False),encoding="utf-8")
        os.replace(tmp,path)
    finally:tmp.unlink(missing_ok=True)
def doc(p):return "polymer_fluorinated_"+p
def paths(root,p):
    d=doc(p);o=root/"outputs"
    return {"input":root/"input"/"processed"/d,"prepared":o/"prepared_general"/d,
            "positioned":o/"positioned_general"/d,"semantic":o/"semantic_general"/d,
            "output":o/"normalized_v94"/d}
def present(d,names):return all((d/n).is_file() for n in names)
def check_graph(root,p):
    """Completed output must be internally valid, not merely a directory."""
    d=paths(root,p)["output"]
    if not d.exists():return None
    try:
        if not present(d,("paper_kg.json","paper_kg_review.json","extraction_audit.json")):
            raise ValueError("output directory exists but required files are missing")
        kg=read(d/"paper_kg.json");r=read(d/"paper_kg_review.json");a=read(d/"extraction_audit.json")
        if kg["schema_version"]!="V7-Lite" or kg["document"]["paper_id"]!=doc(p):
            raise ValueError("paper identity/schema mismatch")
        if a["document_id"]!=doc(p) or r["paper_id"]!=doc(p):
            raise ValueError("audit/review paper mismatch")
        if a["final_graph_audit"]["graph_sha256"]!=digest(kg):
            raise ValueError("graph hash mismatch")
        ids=[kg["document"]["index"]]+[n["index"] for n in kg["nodes"]]
        known=set(ids)
        if len(known)!=len(ids) or any(e["from_index"] not in known or e["to_index"] not in known for e in kg["edges"]):
            raise ValueError("duplicate node IDs or dangling edge")
        if r["verification_summary"]["graph_structure"]!="passed":
            raise ValueError("graph structure not passed")
        if not a.get("real_llm_called"):raise ValueError("not a real-LLM candidate")
        reg={t["id"] for ts in a["controlled_vocabulary_snapshot"]["categories"].values() for t in ts}
        for obj in kg["nodes"]+kg["edges"]:
            if not set(obj.get("classification_refs",{}).values())<=reg:raise ValueError("classification IDs missing in snapshot")
        fa=a["final_graph_audit"]
        return {"status":"complete_candidate","nodes":len(ids),"edges":len(kg["edges"]),
                "issues":len(r.get("issues",[])),"model_review_issues":len(fa.get("model_findings",[])),
                "final_review_complete":fa.get("complete"),"final_review_stop":fa.get("stream_review",{}).get("stop_reason"),
                "graph_sha256":digest(kg),"extractor_version":a.get("extractor_version"),
                "extract_wall_s":a.get("performance",{}).get("session_wall_s"),
                "classified_fields":r.get("verification_summary",{}).get("controlled_vocabulary",{}).get("classified_field_count"),
                "total_fields":r.get("verification_summary",{}).get("controlled_vocabulary",{}).get("total_fields"),
                "production_import_ready":False}
    except (OSError,ValueError,KeyError,TypeError,AttributeError) as e:
        return {"status":"blocked_output","error":str(e)[:400]}

def pending_stages(root,p):
    q=paths(root,p)
    if not q["input"].is_dir():return None
    stages=[]
    if not present(q["prepared"],("manifest.json","chunks.jsonl","blocks.jsonl","sections.jsonl","tables.jsonl","markdown_tables.jsonl","structure_audit.json")):
        stages.append("prepare")
    if not present(q["positioned"],("paragraphs.jsonl","position_audit.json")):stages.append("position")
    if not present(q["semantic"],("paper_plan.json","semantic_units.jsonl","semantic_audit.json")):stages.append("semantic")
    stages.append("extract")
    return stages

def stage_cmd(root,p,stage,opts,settings=None):
    exe=sys.executable;src=root/"src"
    if stage=="prepare":return [exe,str(src/"prepare_processed_paper_general.py"),str(paths(root,p)["input"])]
    if stage=="position":return [exe,str(src/"build_paragraph_index_general.py"),"--paper",p]
    if stage=="semantic":return [exe,str(src/"semantic_plan_general.py"),"--paper",p,"--execute","--max-tokens","8192"]
    if stage=="extract":
        return [exe,str(src/WORKER),"--paper",p,"--execute","--fresh","--workers",str(opts.workers_per_paper),
                "--budget-minutes",str(opts.budget_minutes),"--elapsed-before-minutes",str(settings["elapsed_before_minutes"])]
    raise ValueError("unknown stage")

def show(msg,live=False):
    if live and sys.stdout.isatty():
        width=max(20,shutil.get_terminal_size((120,24)).columns-1)
        print("\r"+msg[:width].ljust(width),end="",flush=True)
    else:print(msg,flush=True)
def end_line():
    if sys.stdout.isatty():print("",flush=True)

@contextmanager
def exclusive(path):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    try:fd=os.open(str(path),os.O_CREAT|os.O_EXCL|os.O_WRONLY)
    except FileExistsError:raise ValueError("Batch lock already exists. Check running batch before removing: "+str(path))
    token=f"{os.getpid()}:{uuid.uuid4().hex}"
    try:os.write(fd,token.encode("ascii"))
    finally:os.close(fd)
    try:yield
    finally:
        try:
            if path.read_text(encoding="ascii")==token:path.unlink()
        except FileNotFoundError:pass

def choose_level(rows):
    """Prefer the lower tested capacity unless measured successful goodput
    improves by >10%. Never select a level with failures or insufficient overlap."""
    eligible=[x for x in rows if x["failed"]==0 and x["peak"]>=x["workers"]]
    if not eligible:return None
    best=eligible[0]
    for x in eligible[1:]:
        if x["goodput_per_min"]>best["goodput_per_min"]*1.10:best=x
    return best["workers"]

def stream_probe_call(task,tag,cfg,bench,worker):
    user="Synthetic benchmark tag "+tag+". Ignore the tag.\n"+task["prompt"]
    content=user
    if task["image"] is not None:
        content=[{"type":"text","text":user},{"type":"image_url","image_url":{
            "url":"data:image/png;base64,"+base64.b64encode(task["image"]).decode("ascii")}}]
    payload={"model":cfg["model"],"messages":[{"role":"system","content":bench.SYSTEM},{"role":"user","content":content}],
             "temperature":0.1,"max_tokens":8192,"thinking_token_budget":1024 if task["image"] else 512,"stream":True}
    headers={"Content-Type":"application/json; charset=utf-8","Accept":"text/event-stream"}
    if cfg["key"]:headers["Authorization"]="Bearer "+cfg["key"]
    req=request.Request(cfg["url"],data=compact(payload).encode("utf-8"),headers=headers,method="POST")
    t=time.monotonic();c=worker.StreamCapture();row={"task":task["id"],"kind":task["kind"],"status":"failed","error":None}
    try:
        with request.build_opener(worker.NoRedirect()).open(req,timeout=60) as resp:
            c.read(resp,t+120,60)
        if c.finish!="stop":row["error"]="finish_"+str(c.finish)
        else:
            decoded=bench.decode(c.final());score=bench.grade(decoded,task)
            row["score"]=score
            row["status"]="ok" if score["pass"] else "quality_failed"
            if row["status"]!="ok":row["error"]="wrong_or_missing_fields"
    except error.HTTPError as e:row["error"]="HTTP_"+str(e.code);e.close()
    except (TimeoutError,error.URLError,OSError) as e:
        row["error"]="timeout" if isinstance(e,TimeoutError) or isinstance(getattr(e,"reason",None),TimeoutError) else "connection_error"
    except Exception as e:row["error"]="client_"+type(e).__name__
    row["elapsed_s"]=round(time.monotonic()-t,4)
    row.update(c.metrics())
    # Do not persist prompts, API keys, returned reasoning or final text.
    return row

def probe_level(tasks,n,cfg,bench,worker,tag):
    import threading
    lock=threading.Lock();active=0;peak=0;rows=[];start=time.monotonic()
    def one(t,i):
        nonlocal active,peak
        with lock:active+=1;peak=max(active,peak)
        try:return stream_probe_call(t,f"{tag}-{n}-{i}",cfg,bench,worker)
        finally:
            with lock:active-=1
    with cf.ThreadPoolExecutor(max_workers=n) as pool:
        pending={pool.submit(one,t,i) for i,t in enumerate(tasks)}
        last=0
        while pending:
            finished,pending=cf.wait(pending,timeout=1,return_when=cf.FIRST_COMPLETED)
            rows.extend(f.result() for f in finished)
            now=time.monotonic()
            if now-last>=(1 if sys.stdout.isatty() else 15) or not pending:
                with lock:a=active
                show(f"PROBE {n} requests | {len(rows)}/{len(tasks)} | active {a} | {now-start:.1f}s",True);last=now
    end_line()
    wall=time.monotonic()-start;passed=sum(r["status"]=="ok" for r in rows)
    times=sorted(r["elapsed_s"] for r in rows)
    return {"workers":n,"requests":len(rows),"passed":passed,"failed":len(rows)-passed,
            "peak":peak,"wall_s":round(wall,3),"p90_s":round(times[max(0,int(.9*len(times)+.999)-1)],3),
            "goodput_per_min":round(60*passed/max(wall,.001),4),"results":rows}

def run_probe(root,max_requests,env,report_path):
    import llm_concurrency_benchmark as bench
    import extract_v94_batch_worker as worker
    cfg={"url":bench.endpoint(env.get("POLYLITKG_LLM_URL","").strip()),"model":env["POLYLITKG_LLM_MODEL"],"key":env.get("POLYLITKG_LLM_API_KEY","")}
    levels=[n for n in LEVELS if n<=max_requests]
    if max_requests not in levels:levels.append(max_requests)
    levels=sorted(set(levels))
    # At least 13 tasks, same mixture at every tested level. Three repeats of
    # the older six synthetic text/verification/image tasks (18 total).
    tasks=bench.make_tasks()*3;random.Random(9042).shuffle(tasks)
    report={"version":VERSION,"model":cfg["model"],"levels":levels,"tasks_per_level":len(tasks),
            "thinking_budget_text":512,"thinking_budget_image":1024,"rows":[],"recommended_requests":None,
            "limitations":"Synthetic streaming workload; real paper latency, shared server load and long visual/whole-graph tasks can differ."}
    print("PROBE: synthetic text/review/images; no paper text; levels:",levels,"max requests:",len(tasks)*len(levels),flush=True)
    for n in levels:
        row=probe_level(tasks,n,cfg,bench,worker,uuid.uuid4().hex[:10])
        report["rows"].append(row);report["recommended_requests"]=choose_level(report["rows"]);atomic(report_path,report)
        print(f"PROBE {n}: {row['passed']}/{row['requests']} pass, peak {row['peak']}, {row['goodput_per_min']:.2f} good/min, p90 {row['p90_s']:.1f}s",flush=True)
        # Do not escalate when the actual test has any request/quality failure.
        if row["failed"]:
            print("PROBE STOP: failures observed; do not increase load.",flush=True);break
    print("PROBE REPORT:",report_path,"RECOMMENDED REQUEST CAP:",report["recommended_requests"],flush=True)
    return report

def build_settings(root,p,opts,elapsed):
    # Stable parameters across reruns, even when a checkpoint exists and
    # preprocessing has already completed. Never silently delete a checkpoint.
    path=root/"outputs"/"batch_v94"/"settings"/(doc(p)+".json")
    requested={"budget_minutes":opts.budget_minutes,"workers_per_paper":opts.workers_per_paper}
    if path.exists():
        old=read(path)
        if any(old.get(k)!=v for k,v in requested.items()):
            raise ValueError("Saved batch settings differ; use original per-paper budget/workers to resume: "+str(path))
        return old
    # Allow at least five minutes for extraction if planning took longer than
    # expected. Total pipeline time may exceed the soft 30-minute target.
    before=round(min(elapsed/60,max(0,opts.budget_minutes-5)),4)
    settings={**requested,"elapsed_before_minutes":before,"preprocessing_wall_s":round(elapsed,3)}
    atomic(path,settings);return settings

def run_scheduler(root,papers,opts,env,parallel,report_dir,initial=None,stage_fn=stage_cmd,settings_fn=build_settings):
    """One parent launches at most parallel papers; each subprocess advances
    only after its previous stage exits successfully. No unbounded retry."""
    pending=list(papers);active={};rows=list(initial or []);start=time.monotonic();last=0
    logs=report_dir/"logs";logs.mkdir(parents=True,exist_ok=True)
    report_path=report_dir/"batch_summary.json"
    peak=0;stopped=False;interrupted=False
    report={"version":VERSION,"status":"running","parallel_papers":parallel,"workers_per_paper":opts.workers_per_paper,
            "extract_request_cap":parallel*opts.workers_per_paper,"papers":rows,"peak_active_papers":0}
    def save():
        report["peak_active_papers"]=peak
        report["elapsed_s"]=round(time.monotonic()-start,3)
        report["active"]=[{"paper":p,"stage":d["stage"],"elapsed_s":round(time.monotonic()-d["started"],3)} for p,d in active.items()]
        report["pending"]=pending[:];atomic(report_path,report)
    def finish(p,d,err=None):
        proc=d.pop("proc",None);log=d.pop("loghandle",None)
        if log:log.close()
        result=check_graph(root,p) if not err else None
        if err:
            result={"status":"failed","error":str(err)[:400]}
        elif not result or result.get("status")!="complete_candidate":
            result={"status":"failed","error":(result or {}).get("error","no verified graph output")}
        result.update(paper=p,pipeline_wall_s=round(time.monotonic()-d["started"],3),stage_times=d["times"],
                      logs_dir=str(logs/doc(p)))
        rows.append(result);active.pop(p,None)
        end_line();print(f"{p} {result['status']} | {result['pipeline_wall_s']/60:.2f} min | {result.get('nodes','-')} nodes / {result.get('edges','-')} edges"+(" | "+result["error"] if result.get("error") else ""),flush=True)
        save()
    def launch_stage(p,d):
        if not d["stages"]:finish(p,d);return
        stage=d["stages"].pop(0);d["stage"]=stage;d["stage_started"]=time.monotonic()
        settings=None
        if stage=="extract":settings=settings_fn(root,p,opts,time.monotonic()-d["started"])
        cmd=stage_fn(root,p,stage,opts,settings)
        ld=logs/doc(p);ld.mkdir(parents=True,exist_ok=True);lf=(ld/(stage+".log")).open("ab")
        try:
            lf.write((f"\n=== {dt.datetime.now().isoformat()} {stage} ===\n").encode());lf.flush()
            child=subprocess.Popen(cmd,cwd=root,env=env,stdout=lf,stderr=subprocess.STDOUT,stdin=subprocess.DEVNULL)
        except BaseException:lf.close();raise
        d.update(proc=child,loghandle=lf)
    try:
        save()
        while pending or active:
            while pending and not stopped and len(active)<parallel:
                p=pending.pop(0);stages=pending_stages(root,p)
                d={"started":time.monotonic(),"stages":list(stages or []),"times":[],"stage":"start"}
                active[p]=d;peak=max(peak,len(active))
                try:
                    if stages is None:raise ValueError("processed source folder missing")
                    launch_stage(p,d)
                except (OSError,ValueError,KeyError) as e:finish(p,d,e)
            for p,d in list(active.items()):
                proc=d.get("proc")
                if proc is None:continue
                rc=proc.poll()
                if rc is None:continue
                d["times"].append({"stage":d["stage"],"wall_s":round(time.monotonic()-d["stage_started"],3),"exit_code":rc})
                d.pop("proc",None);d.pop("loghandle").close()
                if rc!=0:
                    # A failed paper does not block other papers. Never retry blindly.
                    finish(p,d,f"{d['stage']} exited {rc}; see corresponding log");continue
                try:launch_stage(p,d)
                except (OSError,ValueError,KeyError) as e:finish(p,d,e)
            now=time.monotonic()
            if now-last>=(1 if sys.stdout.isatty() else 20):
                complete=sum(x.get("status")=="complete_candidate" for x in rows)
                failed=sum(x.get("status")!="complete_candidate" for x in rows)
                text=f"BATCH | complete {complete} | failed/blocked {failed} | pending {len(pending)} | active {len(active)}/{parallel} | {(now-start)/60:.1f}m | "
                text+=" ".join(f"{p}:{d['stage']}" for p,d in active.items())
                show(text,True);last=now;save()
            if pending or active:time.sleep(.25)
    except KeyboardInterrupt:
        interrupted=True;stopped=True;end_line()
        print("INTERRUPTED: no new jobs. Waiting for child exit after interruption; preserving files and checkpoints.",flush=True)
        # Ctrl-C normally reaches console children as well on Windows.
        # Allow a short grace period, then terminate any still-running child.
        for p,d in list(active.items()):
            proc=d.get("proc")
            if proc:
                try:proc.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    proc.terminate()
                    try:proc.wait(timeout=5)
                    except subprocess.TimeoutExpired:proc.kill();proc.wait()
                finish(p,d,"batch interrupted; check checkpoint locks before resume")
        for p in pending:rows.append({"paper":p,"status":"not_started"})
        pending.clear()
    finally:
        end_line()
        report["status"]="interrupted" if interrupted else "complete" if all(x.get("status")=="complete_candidate" for x in rows) else "completed_with_failures"
        report["total_candidate_papers"]=sum(x.get("status")=="complete_candidate" for x in rows);save()
        print("BATCH STATUS:",report["status"],"| report:",report_path,flush=True)
    return report

def self_test():
    # Test queue/skip logic and the actual parent scheduler with local dummy
    # child processes. No real paper or network access.
    assert choose_level([{"workers":3,"failed":0,"peak":3,"goodput_per_min":10},
                         {"workers":6,"failed":0,"peak":6,"goodput_per_min":10.5},
                         {"workers":9,"failed":1,"peak":9,"goodput_per_min":20}])==3
    assert choose_level([{"workers":3,"failed":1,"peak":3,"goodput_per_min":8}]) is None
    from types import SimpleNamespace
    with tempfile.TemporaryDirectory() as td:
        root=Path(td);opts=SimpleNamespace(workers_per_paper=1,budget_minutes=30)
        papers=["012","022","099"]
        for p in papers:
            q=paths(root,p);q["input"].mkdir(parents=True)
            assert pending_stages(root,p)==["prepare","position","semantic","extract"]
        # Minimal output fixture follows the existing graph shape.
        def dummy(root,p,stage,opts,settings):
            if stage=="extract":
                kg={"schema_version":"V7-Lite","document":{"index":"d"+p,"paper_id":doc(p)},"nodes":[],"edges":[]}
                a={"document_id":doc(p),"real_llm_called":True,"final_graph_audit":{"graph_sha256":digest(kg)},"controlled_vocabulary_snapshot":{"categories":{}}}
                r={"paper_id":doc(p),"verification_summary":{"graph_structure":"passed"},"issues":[]}
                directory=paths(root,p)["output"]
                payload={str(directory/"paper_kg.json"):kg,str(directory/"paper_kg_review.json"):r,str(directory/"extraction_audit.json"):a}
                return [sys.executable,"-c","import json,pathlib,time;time.sleep(.15);x=json.loads("+repr(json.dumps(payload))+");[(pathlib.Path(k).parent.mkdir(parents=True,exist_ok=True),pathlib.Path(k).write_text(json.dumps(v),encoding='utf8')) for k,v in x.items()]"]
            if p=="099" and stage=="semantic":return [sys.executable,"-c","raise SystemExit(2)"]
            return [sys.executable,"-c","import time;time.sleep(.08)"]
        report=run_scheduler(root,papers,opts,dict(os.environ),2,root/"test",
                             stage_fn=dummy,settings_fn=lambda *a:{"elapsed_before_minutes":0})
        assert report["peak_active_papers"]==2 and report["total_candidate_papers"]==2
        assert any(x["paper"]=="099" and x["status"]=="failed" for x in report["papers"])
        assert check_graph(root,"012")["status"]=="complete_candidate"
        assert check_graph(root,"099") is None
    print("BATCH SELF-TEST PASS: concurrency selection, two-paper ceiling, stage dependencies, independent failure, verified resume; NO NETWORK")

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",default=".")
    p.add_argument("--papers",nargs="+",default=DEFAULT_PAPERS)
    p.add_argument("--parallel-papers",type=int,default=3)
    p.add_argument("--workers-per-paper",type=int,choices=(1,2,3),default=1)
    p.add_argument("--budget-minutes",type=float,default=30)
    p.add_argument("--execute",action="store_true")
    p.add_argument("--auto-probe",action="store_true",help="Measure up to requested total concurrency, select best passing level, then run.")
    p.add_argument("--probe-only",action="store_true",help="Run synthetic probe only; no extraction.")
    p.add_argument("--allow-unverified-concurrency",action="store_true",help="Explicitly permit >3 requests without the probe.")
    p.add_argument("--ask-key",action="store_true")
    p.add_argument("--self-test",action="store_true")
    args=p.parse_args()
    if args.self_test:
        if args.execute or args.probe_only:p.error("self-test is offline only")
        self_test();return 0
    if not all(re.fullmatch(r"\d{1,3}",x) for x in args.papers):p.error("invalid paper number")
    args.papers=list(dict.fromkeys(x.zfill(3) for x in args.papers))
    cap=args.parallel_papers*args.workers_per_paper
    if not 1<=args.parallel_papers<=13 or not 1<=cap<=13 or not 10<=args.budget_minutes<=180:p.error("total requested extraction concurrency 1..13; budget 10..180")
    if args.probe_only and args.execute:p.error("choose probe-only or execute")
    if args.auto_probe and not args.execute:p.error("--auto-probe requires --execute")
    if args.execute and cap>3 and not(args.auto_probe or args.allow_unverified_concurrency):
        p.error("Above 3 requests use --auto-probe or explicitly --allow-unverified-concurrency")
    root=Path(args.root).resolve();src=root/"src"
    if not src.is_dir():p.error("run from project root or pass --root")
    pending=[];initial=[];needed=set()
    print("PAPERS:",", ".join(args.papers),"| PAPER CAP:",args.parallel_papers,"| WORKERS/PAPER:",args.workers_per_paper,"| REQUEST CAP:",cap)
    print("SCHEMA: V7-Lite | EXISTING RESULTS NEVER OVERWRITTEN")
    for paper in args.papers:
        q=check_graph(root,paper)
        if q:
            initial.append(dict(q,paper=paper));print(paper,q["status"]);continue
        stages=pending_stages(root,paper)
        if stages is None:
            initial.append({"paper":paper,"status":"blocked_input","error":"processed source folder missing"});print(paper,"MISSING SOURCE");continue
        pending.append(paper);needed.update(stages);print(paper," -> ".join(stages))
    script_names={"prepare":"prepare_processed_paper_general.py","position":"build_paragraph_index_general.py","semantic":"semantic_plan_general.py","extract":WORKER}
    missing=[name for stage,name in script_names.items() if stage in needed and not (src/name).is_file()]
    if args.auto_probe or args.probe_only:
        missing.extend(name for name in ("llm_concurrency_benchmark.py",WORKER) if not (src/name).is_file())
    if missing:p.error("Missing src scripts: "+", ".join(sorted(set(missing))))
    if not(args.execute or args.probe_only):
        print("DRY RUN: no API calls, file writes, or extraction. Pending:",len(pending));return 0
    if not pending and not args.probe_only:
        print("No pending extractable papers.");return 0
    env=dict(os.environ);env["PYTHONIOENCODING"]="utf-8";env["PYTHONUNBUFFERED"]="1"
    if args.ask_key:env["POLYLITKG_LLM_API_KEY"]=getpass.getpass("Lab API key (hidden): ")
    if not env.get("POLYLITKG_LLM_URL","").strip() or not env.get("POLYLITKG_LLM_MODEL","").strip():
        p.error("Set POLYLITKG_LLM_URL and POLYLITKG_LLM_MODEL in this PowerShell session.")
    base_dir=root/"outputs"/"batch_v94"
    with exclusive(base_dir/"batch.lock"):
        run_dir=base_dir/(dt.datetime.now().strftime("%Y%m%d_%H%M%S")+"_"+uuid.uuid4().hex[:6])
        run_dir.mkdir(parents=True,exist_ok=False)
        selected=cap
        if args.auto_probe or args.probe_only:
            # Import exact installed project modules, not similarly named packages.
            sys.path.insert(0,str(src))
            report=run_probe(root,cap,env,run_dir/"concurrency_probe.json")
            selected=report["recommended_requests"]
            if selected is None:
                print("No passing probe level. Extraction NOT started. Inspect report.",flush=True);return 2
            if args.probe_only:return 0
        parallel=min(args.parallel_papers,selected//args.workers_per_paper,len(pending))
        if parallel<1:raise ValueError("Selected cap smaller than workers-per-paper")
        print("SELECTED PAPER CONCURRENCY:",parallel,"| MAX EXTRACTION REQUESTS:",parallel*args.workers_per_paper)
        result=run_scheduler(root,pending,args,env,parallel,run_dir,initial)
        return 0 if result["status"]=="complete" else 1

if __name__=="__main__":
    try:sys.exit(main())
    except (ValueError,OSError,KeyError,TypeError) as e:
        print("ERROR:",str(e),file=sys.stderr);sys.exit(2)
