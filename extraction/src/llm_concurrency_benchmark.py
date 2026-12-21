#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""PolyLitKG LLM concurrency benchmark. No paper files or KG writes.
Default: dry run. --execute uses the configured lab API, once per request.
All scientific examples and images are synthetic; no real paper is transmitted.
"""
from __future__ import annotations

import argparse
import base64
import concurrent.futures as cf
import datetime as dt
import getpass
import hashlib
import json
import math
import os
from pathlib import Path
import random
import re
import statistics
import struct
import sys
import threading
import time
import uuid
import zlib
from urllib import request, error, parse

VERSION = "concurrency-benchmark-1.0"
SYSTEM = ("You are a scientific data extraction and verification assistant. "
          "Use only supplied evidence. Return exactly one valid JSON object, "
          "without markdown or commentary. Never invent missing data.")

def jd(x):
    return json.dumps(x, ensure_ascii=False, separators=(",", ":"), allow_nan=False)

# Tiny bitmap font for synthetic visual tasks; no external packages.
FONT = {
    "0": ["111","101","101","101","111"],
    "1": ["010","110","010","010","111"],
    "2": ["111","001","111","100","111"],
    "3": ["111","001","111","001","111"],
    "4": ["101","101","111","001","001"],
    "5": ["111","100","111","001","111"],
    "6": ["111","100","111","101","111"],
    "7": ["111","001","010","010","010"],
    "8": ["111","101","111","101","111"],
    "9": ["111","101","111","001","111"],
    "S": ["111","100","111","001","111"],
    "A": ["010","101","111","101","101"],
    "B": ["110","101","110","101","110"],
    "C": ["111","100","100","100","111"],
    ".": ["000","000","000","000","010"],
}

def table_png(rows):
    w, h = 960, 630
    pix = bytearray(bytes([250, 251, 252]) * (w*h))
    ink = (25, 45, 67)
    line = (179, 194, 205)
    def rect(x, y, a, b, rgb):
        assert 0 <= x < a <= w and 0 <= y < b <= h
        block = bytes(rgb)*(a-x)
        for yy in range(y,b):
            p = (yy*w+x)*3
            pix[p:p+len(block)] = block
    def draw(s, x, y, scale=8):
        for ch in s:
            for dy, bits in enumerate(FONT[ch]):
                for dx, bit in enumerate(bits):
                    if bit == "1":
                        rect(x+dx*scale,y+dy*scale,x+(dx+1)*scale,y+(dy+1)*scale,ink)
            x += 4*scale
    rect(32, 22, 928, 92, (219, 233, 240))
    cols = [70, 300, 520, 750]
    for x, t in zip(cols, ("S","A","B","C")):
        draw(t,x,36)
    for i, row in enumerate(rows):
        top = 100+i*82
        if i%2==0:
            rect(32,top,928,top+76,(238,244,247))
        for x, t in zip(cols, (row["id"],str(row["a"]),str(row["b"]),str(row["c"]))):
            draw(t,x,top+13)
        rect(32,top+76,928,top+78,line)
    raw = b"".join(b"\0"+pix[y*w*3:(y+1)*w*3] for y in range(h))
    def chunk(tag,data):
        return struct.pack(">I",len(data))+tag+data+struct.pack(">I",zlib.crc32(tag+data)&0xffffffff)
    return (b"\x89PNG\r\n\x1a\n"+chunk(b"IHDR",struct.pack(">2I5B",w,h,8,2,0,0,0))
            +chunk(b"IDAT",zlib.compress(raw,6))+chunk(b"IEND",b""))

def make_tasks():
    tasks=[]
    for k in range(4):
        rng=random.Random(8901+k)
        mode="text_extract" if k<2 else "fact_review"
        paragraphs=[]
        expected=[]
        candidates=[]
        for i in range(12):
            ident=f"S{k+1}{i+1:02d}"
            ref=f"P{i+1:02d}"
            ratio=rng.choice([0,5,10,15,20,25])
            temp=rng.choice([25,40,60,80])
            value=rng.randint(110,980)
            anneal=rng.choice([70,90,110,130])
            duration=rng.choice([30,45,60,90])
            other=value+17
            quote=(f"At {temp} C, the ionic conductivity of {ident} was "
                   f"{value} uS/cm.")
            paragraphs.append(
                f"{ref}: Sample {ident} was prepared by mixing a polymer with "
                f"an inorganic filler at a mass ratio of 100:{ratio}. The dispersion "
                f"was cast and annealed at {anneal} C for {duration} min. "
                "The following measurement refers to the final dry membrane, not "
                f"to the wet intermediate. {quote} A distinct reference membrane "
                f"showed {other} uS/cm under its own conditions; that reference "
                "value must not be attributed to the named sample. The authors "
                "reported the conductivity using impedance spectroscopy; no "
                "uncertainty or second measured temperature is supplied.")
            truth={"id":ident,"paragraph":ref,"value":value,"unit":"uS/cm",
                   "temperature_C":temp,"ratio":[100,ratio],"evidence":quote}
            if mode=="text_extract":
                expected.append(truth)
            else:
                claim=dict(truth)
                change=i%4
                if change==1: claim["value"]=other
                if change==2: claim["temperature_C"]=temp+10
                if change==3: claim["ratio"]=[100,ratio+1]
                candidates.append(claim)
                expected.append({"id":ident,"status":("supported" if change==0 else "unsupported"),
                                 "corrected_value":value,"corrected_temperature_C":temp,
                                 "corrected_ratio":[100,ratio]})
        if mode=="text_extract":
            instructions=(
                "Extract exactly one ionic-conductivity record for each named sample. "
                "Include the associated preparation mass ratio, measurement temperature, "
                "paragraph id and verbatim complete measurement sentence. Do not use "
                "annealing temperature, reference values or inferred data. "
                'Return {"rows":[{"id":"sample name","paragraph":"Pxx",'
                '"value":123,"unit":"uS/cm","temperature_C":25,"ratio":[100,5],'
                '"evidence":"verbatim sentence"}]}. All numeric fields are JSON numbers. '
                "Return all 12 rows.\n")
        else:
            instructions=(
                "Independently check each candidate against its cited paragraph. "
                "Status is supported only if every field is correct, otherwise unsupported. "
                "For every row supply the source-correct conductivity, temperature and ratio "
                "even if the candidate was already correct. No inferred facts. "
                'Return {"rows":[{"id":"sample name","status":"supported or unsupported",'
                '"corrected_value":123,"corrected_temperature_C":25,'
                '"corrected_ratio":[100,5]}]}. Return all 12 rows. '
                "All numeric fields are JSON numbers.\nCANDIDATES:\n"+jd(candidates)+"\n")
        tasks.append({"id":f"{mode}_{k+1}","kind":mode,
                      "prompt":instructions+"\nSYNTHETIC SOURCE:\n"+"\n\n".join(paragraphs),
                      "expected":expected,"image":None})
    for k in range(2):
        rng=random.Random(9121+k)
        rows=[{"id":f"S{i+1:02d}","a":rng.randint(110,990),
               "b":rng.randint(20,80),"c":rng.randint(10,99)} for i in range(6)]
        tasks.append({"id":f"visual_table_{k+1}","kind":"visual",
                      "prompt":("Read the attached synthetic experimental table. Its first column "
                                "S is the sample identifier; A, B and C are the three integer "
                                "measurements. Return exactly all six visible rows in JSON as "
                                '{"rows":[{"id":"S01","a":123,"b":45,"c":67}]}. '
                                "The example values merely illustrate the format, not the answer. "
                                "Use the image; do not infer any illegible value."),
                      "expected":rows,"image":table_png(rows)})
    return tasks

def decode(s):
    if not isinstance(s,str) or not s.strip():
        raise ValueError("missing_final_content")
    s=s.strip()
    m=re.fullmatch(r"```(?:json)?\s*(.*?)\s*```",s,re.S|re.I)
    if m:
        s=m.group(1)
    obj=json.loads(s)
    if not isinstance(obj,dict) or not isinstance(obj.get("rows"),list):
        raise ValueError("invalid_rows_envelope")
    if any(not isinstance(r,dict) or not isinstance(r.get("id"),str) for r in obj["rows"]):
        raise ValueError("invalid_row_structure")
    ids=[r["id"] for r in obj["rows"]]
    if len(ids)!=len(set(ids)):
        raise ValueError("duplicate_row_ids")
    return obj

def same(a,b):
    if isinstance(b,bool):
        return a is b
    if isinstance(b,(int,float)):
        return isinstance(a,(int,float)) and not isinstance(a,bool) and a==b
    if isinstance(b,list):
        return isinstance(a,list) and len(a)==len(b) and all(same(x,y) for x,y in zip(a,b))
    return type(a)==type(b) and a==b

def grade(obj,task):
    got={r["id"]:r for r in obj["rows"]}
    exp={r["id"]:r for r in task["expected"]}
    missing=sorted(set(exp)-set(got))
    extra=sorted(set(got)-set(exp))
    failures=[]
    total=correct=0
    for ident,row in exp.items():
        for field,v in row.items():
            if field=="id":
                continue
            total+=1
            if ident in got and same(got[ident].get(field),v):
                correct+=1
            else:
                failures.append({"id":ident,"field":field})
    return {"correct":correct,"total":total,"missing_ids":missing,"extra_ids":extra,
            "wrong_fields":failures,"pass":correct==total and not missing and not extra}

class NoRedirect(request.HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):
        return None

def endpoint(url):
    p=parse.urlsplit(url)
    if (p.scheme not in ("http","https") or not p.hostname or p.username or p.password
            or p.query or p.fragment or not p.path.rstrip("/").endswith("/chat/completions")):
        raise ValueError("Set POLYLITKG_LLM_URL to the full /chat/completions endpoint.")
    return url

def api_call(task,cfg,tag):
    # Use a distinct leading tag to avoid identical whole-prompt cache replay.
    # Server-side prefix caching and other traffic cannot be controlled here.
    user=f"Benchmark run tag {tag}. Ignore this tag in your answer.\n"+task["prompt"]
    content=user
    if task["image"] is not None:
        content=[{"type":"text","text":user},{"type":"image_url","image_url":{
            "url":"data:image/png;base64,"+base64.b64encode(task["image"]).decode("ascii")}}]
    body=jd({"model":cfg["model"],"messages":[{"role":"system","content":SYSTEM},
                {"role":"user","content":content}],"temperature":0.1,
                "max_tokens":cfg["max_tokens"],"stream":False}).encode("utf-8")
    headers={"Content-Type":"application/json; charset=utf-8"}
    if cfg["key"]:
        headers["Authorization"]="Bearer "+cfg["key"]
    req=request.Request(cfg["url"],data=body,headers=headers,method="POST")
    opener=request.build_opener(NoRedirect())
    meta={"request_bytes":len(body),"http_status":None,"finish_reason":None,
          "usage":{},"status":"failed","error":None}
    t=time.monotonic()
    try:
        with opener.open(req,timeout=cfg["timeout"]) as resp:
            meta["http_status"]=resp.status
            raw=resp.read(8*1024*1024+1)
        meta["http_s"]=round(time.monotonic()-t,4)
        if len(raw)>8*1024*1024:
            meta["error"]="response_too_large"
            return meta
        envelope=json.loads(raw)
        choice=envelope["choices"][0]
        reason=choice.get("finish_reason")
        meta["finish_reason"]=reason
        usage=envelope.get("usage") or {}
        if not isinstance(usage,dict):
            usage={}
        details=usage.get("completion_tokens_details") or {}
        if not isinstance(details,dict):
            details={}
        meta["usage"]={k:v for k,v in {
            "prompt_tokens":usage.get("prompt_tokens"),
            "completion_tokens":usage.get("completion_tokens"),
            "reasoning_tokens":details.get("reasoning_tokens",usage.get("reasoning_tokens"))
        }.items() if isinstance(v,(int,float)) and not isinstance(v,bool)}
        if reason!="stop":
            meta["error"]="truncated" if reason=="length" else "unexpected_finish_reason"
            return meta
        obj=decode(choice["message"].get("content"))
        meta["score"]=grade(obj,task)
        meta["status"]="ok" if meta["score"]["pass"] else "quality_failed"
        if meta["status"]!="ok":
            meta["error"]="wrong_or_missing_fields"
    except error.HTTPError as e:
        meta["http_status"]=e.code
        meta["error"]="HTTP_"+str(e.code)
        e.close()
    except (TimeoutError,error.URLError,OSError) as e:
        why=getattr(e,"reason",None)
        meta["error"]="timeout" if isinstance(e,TimeoutError) or isinstance(why,TimeoutError) else "connection_error"
    except (ValueError,TypeError,KeyError,IndexError,AttributeError):
        meta["error"]="invalid_api_or_model_json"
    finally:
        meta.setdefault("http_s",round(time.monotonic()-t,4))
    return meta

def percentile(a,p):
    if not a:
        return None
    a=sorted(a)
    x=(len(a)-1)*p
    lo=int(x); hi=min(lo+1,len(a)-1)
    return round(a[lo]+(a[hi]-a[lo])*(x-lo),3)

def batch(tasks,workers,call,run_tag,quiet=False):
    lock=threading.Lock()
    active=peak=0
    start=time.monotonic()
    def one(task,i):
        nonlocal active,peak
        with lock:
            active+=1
            peak=max(peak,active)
        t=time.monotonic()
        try:
            result=call(task,f"{run_tag}-{workers}-{i}")
        except Exception as exc:
            # Do not record arbitrary exception strings or credentials.
            result={"status":"failed","error":"client_"+type(exc).__name__,
                    "usage":{},"http_status":None}
        finally:
            end=time.monotonic()
            with lock:
                active-=1
        result.update(task_id=task["id"],kind=task["kind"],job=i,
                      start_s=round(t-start,4),end_s=round(end-start,4),
                      duration_s=round(end-t,4))
        return result
    results=[]
    with cf.ThreadPoolExecutor(max_workers=workers) as ex:
        pending={ex.submit(one,t,i):i for i,t in enumerate(tasks)}
        while pending:
            done,_=cf.wait(pending,timeout=5,return_when=cf.FIRST_COMPLETED)
            for fut in done:
                pending.pop(fut)
                row=fut.result()
                results.append(row)
                if not quiet:
                    print(f"  DONE {row['task_id']} #{row['job']+1}: "
                          f"{row['status']} {row['duration_s']:.2f}s "
                          f"{row.get('error') or ''}",flush=True)
            if not quiet:
                with lock:
                    a=active
                n=len(results); total=len(tasks)
                bar="#"*int(24*n/total)+"-"*(24-int(24*n/total))
                print(f"[workers={workers}] [{bar}] {n}/{total} | active={a} "
                      f"| elapsed={time.monotonic()-start:.1f}s",flush=True)
    wall=time.monotonic()-start
    results.sort(key=lambda r:r["job"])
    ok=[r for r in results if r["status"]=="ok"]
    lat=[r["duration_s"] for r in results]
    total_points=sum(sum(len(row)-1 for row in t["expected"]) for t in tasks)
    correct=sum(r.get("score",{}).get("correct",0) for r in results)
    by_kind={}
    for kind in sorted(set(r["kind"] for r in results)):
        rr=[r for r in results if r["kind"]==kind]
        by_kind[kind]={"requests":len(rr),"passed":sum(r["status"]=="ok" for r in rr),
                       "median_s":percentile([r["duration_s"] for r in rr],.5)}
    return {"workers":workers,"requests":len(results),"passed":len(ok),
            "failed":len(results)-len(ok),"wall_s":round(wall,4),
            "client_peak_in_flight":peak,"request_time_sum_s":round(sum(lat),4),
            "p50_s":percentile(lat,.5),"p90_s":percentile(lat,.9),"p95_s":percentile(lat,.95),
            "successful_requests_per_min":round(60*len(ok)/max(wall,1e-6),4),
            "correct_fields":correct,"total_fields":total_points,
            "field_accuracy":round(correct/total_points,5),"by_kind":by_kind,"results":results}

def decide(rounds):
    b=next((r for r in rounds if r["workers"]==1),None)
    if not b or b["failed"]:
        return {"recommended_workers":None,"reason":"Serial baseline incomplete; investigate before enabling concurrency."}
    best=b
    for r in rounds:
        r["speedup_vs_serial"]=round(b["wall_s"]/max(r["wall_s"],1e-6),3)
        r["throughput_gain_vs_serial"]=round(r["successful_requests_per_min"]/
                                               max(b["successful_requests_per_min"],1e-9),3)
        if (r["workers"]>1 and r["failed"]==0 and r["client_peak_in_flight"]>=r["workers"]
                and r["throughput_gain_vs_serial"]>=1.2
                and (best is b or r["successful_requests_per_min"]>best["successful_requests_per_min"]*1.1)):
            best=r
    return {"recommended_workers":best["workers"],
            "reason":("Provisional: all tasks correct; at least 20% goodput gain over serial; "
                      "prefer lower concurrency unless another level improves goodput by >10%."
                      if best is not b else "No tested parallel level met the conservative goodput and correctness gate."),
            "caveat":"Small sample, client-side overlap only; repeat at representative load before production."}

def write_report(path,obj):
    tmp=path.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj,ensure_ascii=False,indent=2,allow_nan=False),encoding="utf-8")
    os.replace(tmp,path)

def self_test():
    tasks=make_tasks()
    assert len(tasks)==6
    assert len({x["id"] for x in tasks})==6
    for t in tasks:
        assert grade(decode(jd({"rows":t["expected"]})),t)["pass"]
        assert not grade({"rows":[]},t)["pass"]
        if t["image"] is not None:
            assert t["image"].startswith(b"\x89PNG\r\n\x1a\n")
    def fake(t,tag):
        time.sleep(.04)
        return {"status":"ok","error":None,"score":grade({"rows":t["expected"]},t)}
    a=batch(tasks,1,fake,"mock",True)
    b=batch(tasks,3,fake,"mock",True)
    assert a["client_peak_in_flight"]==1 and b["client_peak_in_flight"]==3
    assert a["passed"]==b["passed"]==6
    assert decide([a,b])["recommended_workers"]==3
    print("SELF-TEST PASS: scoring, 6 tasks, PNG generation, client overlap and decision rule. NO API CALLS.")

def main():
    p=argparse.ArgumentParser(description=__doc__)
    mode=p.add_mutually_exclusive_group()
    mode.add_argument("--execute",action="store_true")
    mode.add_argument("--self-test",action="store_true")
    p.add_argument("--levels",nargs="+",type=int,default=[1,2,3])
    p.add_argument("--repeat",type=int,default=1)
    p.add_argument("--max-tokens",type=int,default=8192)
    p.add_argument("--timeout",type=float,default=300)
    p.add_argument("--text-only",action="store_true")
    p.add_argument("--ask-key",action="store_true")
    p.add_argument("--out-dir",type=Path,default=Path("outputs/llm_benchmarks"))
    args=p.parse_args()
    if args.self_test:
        self_test()
        return
    if (not args.levels or args.levels[0]!=1 or args.levels!=sorted(set(args.levels))
            or any(x<1 or x>4 for x in args.levels) or not 1<=args.repeat<=5
            or not 1024<=args.max_tokens<=32768 or not 10<=args.timeout<=900):
        p.error("Levels must start at 1 and increase to at most 4; repeat 1-5; valid timeout and token budget.")
    tasks=[t for t in make_tasks() if not args.text_only or t["kind"]!="visual"]*args.repeat
    random.Random(9042).shuffle(tasks)
    print("MODEL:",os.environ.get("POLYLITKG_LLM_MODEL") or "(not configured)")
    print("LEVELS:",args.levels,"TASKS PER LEVEL:",len(tasks),
          "MAX REQUESTS:",len(tasks)*len(args.levels)+1,"(includes warm-up)")
    print("TASKS:",", ".join(t["id"] for t in tasks))
    print("Synthetic sources only. No extraction/checkpoint/graph/vocabulary changes. No retries.")
    if not args.execute:
        print("DRY RUN: no API requests or reports written.")
        return
    url=endpoint(os.environ.get("POLYLITKG_LLM_URL",""))
    model=os.environ.get("POLYLITKG_LLM_MODEL","").strip()
    if not model:
        p.error("Set POLYLITKG_LLM_MODEL.")
    key=getpass.getpass("API key (hidden): ") if args.ask_key else os.environ.get("POLYLITKG_LLM_API_KEY","")
    if not key:
        print("WARNING: no API key loaded; only an authorized unauthenticated lab endpoint will work.")
    if parse.urlsplit(url).scheme=="http":
        print("WARNING: unencrypted HTTP; use only the trusted lab network.")
    cfg={"url":url,"model":model,"key":key,"timeout":args.timeout,"max_tokens":args.max_tokens}
    tag=uuid.uuid4().hex
    stamp=dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    args.out_dir.mkdir(parents=True,exist_ok=True)
    path=args.out_dir/f"llm_concurrency_{stamp}_{tag[:8]}.json"
    report={"version":VERSION,"created_utc":stamp,"model":model,
            "levels_requested":args.levels,"repeat":args.repeat,"text_only":args.text_only,
            "max_tokens":args.max_tokens,"timeout_s":args.timeout,
            "tasks":[{"id":t["id"],"kind":t["kind"],"prompt_chars":len(t["prompt"]),
                      "image_bytes":len(t["image"] or b""),
                      "prompt_sha256":hashlib.sha256(t["prompt"].encode()).hexdigest(),
                      "image_sha256":hashlib.sha256(t["image"]).hexdigest() if t["image"] else None}
                     for t in tasks],"rounds":[],"status":"running"}
    call=lambda task,token:api_call(task,cfg,token)
    warm={"id":"warmup","kind":"probe","image":None,
          "prompt":'Return {"rows":[{"id":"probe","ok":true}]} exactly.',
          "expected":[{"id":"probe","ok":True}]}
    try:
        print("WARMUP: one small request, excluded from throughput measurements.",flush=True)
        report["warmup"]=batch([warm],1,call,tag+"-warm")["results"][0]
        if report["warmup"]["status"]!="ok":
            report["status"]="warmup_failed"
        else:
            for n in args.levels:
                print(f"\n=== CONCURRENCY {n} ===",flush=True)
                row=batch(tasks,n,call,tag)
                report["rounds"].append(row)
                report["decision"]=decide(report["rounds"])
                write_report(path,report)
                print(f"SUMMARY workers={n} passed={row['passed']}/{row['requests']} "
                      f"wall={row['wall_s']:.2f}s p90={row['p90_s']:.2f}s "
                      f"goodput={row['successful_requests_per_min']:.2f}/min",flush=True)
                if row["failed"]:
                    report["status"]="stopped_after_failed_level"
                    print("STOP: do not increase load after a failed level.",flush=True)
                    break
            else:
                report["status"]="complete"
    except KeyboardInterrupt:
        report["status"]="interrupted"
        print("\nINTERRUPTED: completed rounds retained; in-flight requests may finish.")
    finally:
        report["decision"]=decide(report["rounds"])
        write_report(path,report)
        print("\nBENCHMARK STATUS:",report["status"])
        print("PROVISIONAL RECOMMENDATION:",report["decision"]["recommended_workers"])
        print("REPORT:",path.resolve(),flush=True)
    return 0 if report["status"]=="complete" else 1

if __name__=="__main__":
    try:
        sys.exit(main())
    except (ValueError,OSError) as exc:
        # Configuration error messages above are explicit and do not include key values.
        print("ERROR:",str(exc) if isinstance(exc,ValueError) else type(exc).__name__,file=sys.stderr)
        sys.exit(1)
