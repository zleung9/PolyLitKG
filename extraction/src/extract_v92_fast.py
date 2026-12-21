#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""PolyLitKG V9.2-Fast candidate: one-pass, budgeted small-pilot extraction.
Uses the original V8.1 builder and V9.1 validators; V7-Lite graph schema unchanged.
Run --self-test and dry run first. Requires the existing V9.1 and older dependencies.
No paper-specific scientific facts hardcoded. No production accuracy claim.
"""
from __future__ import annotations
import argparse, base64, copy, getpass, hashlib, json, math, os, re, shutil, sys, threading, time, uuid
from collections import Counter, defaultdict
from pathlib import Path
from urllib import error, parse, request

# Keep the import lazy so the standalone policy checks work without old modules.
VERSION='extract-v9.2-fast-candidate-0.1'
SCHEMA='V7-Lite'

def budget_windows(total):
    """Absolute phase ceilings from session start; unused time flows forward."""
    usable=max(0,total-60)
    return [usable*.65,usable*.83,usable*.95,usable]

def partition_refs(units,rows,primary,limit):
    jobs=[]
    for u in units:
        if u['extraction_role'] not in primary:continue
        batch=[];size=0;part=0
        for pid in u['paragraph_refs']:
            n=len(rows[pid]['text'])
            if batch and size+n>limit:
                jobs.append((u['unit_id'],part,batch));part+=1;batch=[];size=0
            batch.append(pid);size+=n
        if batch:jobs.append((u['unit_id'],part,batch))
    return jobs

def seed_merge(voc,seed,norm):
    """Preserve existing IDs; only add noncolliding candidates."""
    out=copy.deepcopy(voc)
    for cat,terms in seed.get('categories',{}).items():
        dst=out['categories'].setdefault(cat,[])
        for t in terms:
            keys={norm(x) for x in [t['name']]+t['aliases']}
            if any(t['id']==d['id'] or keys & {norm(x) for x in [d['name']]+d['aliases']} for d in dst):
                continue
            dst.append(copy.deepcopy(t))
    return out

def terminal_line(name,done,total,elapsed,remaining,active,cap,width):
    pct=f'{done}/{total}' if total else str(done)
    head=f'{name} {pct} | {elapsed/60:.1f}m | budget {max(0,remaining)/60:.1f}m | W{cap}'
    body=' | '.join(f'{label} {seconds:.0f}s' for label,seconds in active)
    return (head+(' | '+body if body else ''))[:max(20,width-1)]

def policy_test():
    assert all(abs(x-y)<.01 for x,y in zip(budget_windows(1800),[1131,1444.2,1653,1740]))
    rows={str(i):{'text':'a'*100} for i in range(6)}
    units=[{'unit_id':'u','extraction_role':'main','paragraph_refs':list(rows)}]
    jobs=partition_refs(units,rows,{'main'},250)
    assert len(jobs)==3 and [p for _,_,rr in jobs for p in rr]==list(rows)
    a={'format':'polylitkg-controlled-vocabulary-1','categories':{'x':[{'id':'a','name':'A','aliases':[]}]}}
    b={'categories':{'x':[{'id':'b','name':'A','aliases':[]},{'id':'c','name':'C','aliases':[]}]}}
    assert [x['id'] for x in seed_merge(a,b,str)['categories']['x']]==['a','c']
    assert len(terminal_line('Text',2,10,60,600,[('x'*200,1)],3,80))<=79
    print('FAST POLICY SELF-TEST PASS: budget windows, stable partition, vocabulary merge, terminal width; NO NETWORK')

def load_dependencies():
    global base,v81,v8,v7,plan,j,digest,require,text,sha
    import extract_v91_general as base
    v81,v8,v7,plan=base.v81,base.v8,base.v7,base.plan
    j,digest,require,text,sha=base.j,base.digest,base.require,base.text,base.sha

def make_classes():
    class FastProgress(base.Progress):
        def __init__(self,budget):
            super().__init__();self.budget=budget;self.tty=bool(sys.stdout.isatty())
            self.last_display=0;self.last_stage=-1;self.rendered=False
        def show(self):
            with self.lock:
                now=time.monotonic()
                if not self.tty and self.step==self.last_stage and now-self.last_display<60:return
                if self.tty and self.step==self.last_stage and now-self.last_display<.5:return
                if self.step!=self.last_stage and self.rendered:
                    print('',flush=True);self.rendered=False
                self.last_stage=self.step;self.last_display=now
                active=[(label,now-t) for label,t in self.active_requests.values()]
                cap=self.limiter.capacity() if self.limiter else 1
                line=terminal_line(self.name,self.done,self.total,now-self.start,self.budget-(now-self.start),active,cap,shutil.get_terminal_size((120,24)).columns)
                if self.tty:
                    print('\r'+line.ljust(max(20,shutil.get_terminal_size((120,24)).columns-1)),end='',flush=True);self.rendered=True
                else:print(line,flush=True)
        def notice(self,msg):
            with self.lock:
                if self.rendered:print('',flush=True);self.rendered=False
                print(msg,flush=True)
        def heartbeat(self):
            while not self.stop.wait(1):self.show()
        def __exit__(self,*a):
            super().__exit__(*a)
            with self.lock:
                if self.rendered:print('',flush=True);self.rendered=False

    class FastLimiter(base.AdaptiveLimiter):
        def pressure(self,reason):
            # A slow request is not evidence that the server rejects concurrency.
            # Keep the tested three-way capacity. Short cooldown only on explicit
            # 429/503; subsequent independent jobs may proceed.
            if reason not in {'HTTP_429','HTTP_503'}:return
            with self.cv:
                self.events.append({'time_s':round(time.monotonic()-self.start,4),'from':self.limit,'to':self.limit,'reason':reason,'action':'short_cooldown'})
            time.sleep(2)

    class FastClient(base.Client):
        def __init__(self,*a,progress,**kw):
            super().__init__(*a,progress=progress,**kw)
            self.limiter=FastLimiter(self.args.workers);progress.limiter=self.limiter
            self.deadline=progress.start+self.args.budget_minutes*60-60
            self.stage_deadline=self.deadline;self.skipped=[]
        def remaining(self):
            return min(self.deadline,self.stage_deadline)-time.monotonic()
        def _ask_locked(self,label,prompt,check,images,started,image_meta,cache_key):
            with self.state_lock:
                cached=self.data['calls'].get(cache_key)
                obj=copy.deepcopy(cached['response']) if cached is not None else None
            if cached is not None:
                check(obj)
                with self.state_lock:self.cache_hits+=1
                self.progress.request_finished(cached=True);return obj
            if self.remaining() < 8:
                with self.state_lock:self.skipped.append({'label':label,'reason':'stage_or_paper_budget_exhausted'})
                raise v8.ModelOutputError('stage or paper budget exhausted')
            content=prompt
            if images:
                content=[{'type':'text','text':prompt}]
                for im in images:content.extend([{'type':'text','text':j(im['source'])},{'type':'image_url','image_url':{'url':f"data:{im['mime']};base64,"+base64.b64encode(im['bytes']).decode('ascii')}}])
            budget=self.args.max_tokens; last=''; image_encode_s=time.monotonic()-started
            for n in range(1):
                t=time.monotonic(); meta={'label':label,'attempt':n+1,'budget':budget,'image_sources':image_meta,'prompt_chars':len(prompt),'image_bytes':sum(len(im['bytes']) for im in images),'timing':{'image_encode_and_cache_key_s':round(image_encode_s,4) if n==0 else 0},'status':'failed'}
                meta['session_id']=self.session_id;meta['start_s_this_session']=round(t-self.session_start,4)
                self.progress.active(label+' attempt '+str(n+1)); success=False; fatal=None;cache_entry=None
                try:
                    b=time.monotonic();messages=[{'role':'system','content':v8.SYSTEM},{'role':'user','content':content}]
                    if last:messages.append({'role':'user','content':'Previous response failed: '+last[:300]+'. Return the requested JSON object.'})
                    body=j({'model':self.model,'messages':messages,'temperature':0.1,'max_tokens':budget}).encode('utf-8');headers={'Content-Type':'application/json; charset=utf-8'}
                    if self.key:headers['Authorization']='Bearer '+self.key
                    req=request.Request(self.url,data=body,headers=headers,method='POST');meta['request_bytes']=len(body);meta['timing']['request_build_s']=round(time.monotonic()-b,4)
                    with self.limiter.slot() as queue_s:
                        meta['timing']['client_queue_s']=round(queue_s,4)
                        b=time.monotonic();meta['http_start_s_this_session']=round(b-self.session_start,4)
                        try:
                            remaining=self.remaining()
                            if remaining<5:raise v8.ModelOutputError('stage or paper budget exhausted before HTTP')
                            with request.urlopen(req,timeout=min(self.args.timeout,remaining)) as resp:raw_bytes=resp.read()
                        except error.HTTPError as e:
                            if e.code in {429,503}:self.limiter.pressure('HTTP_'+str(e.code))
                            raise
                        except (error.URLError,TimeoutError,OSError) as e:
                            if isinstance(e,TimeoutError) or isinstance(getattr(e,'reason',None),TimeoutError):self.limiter.pressure('timeout')
                            raise
                        finally:
                            meta['timing']['http_request_s']=round(time.monotonic()-b,4)
                            meta['http_end_s_this_session']=round(time.monotonic()-self.session_start,4)
                    b=time.monotonic();raw=json.loads(raw_bytes);ch=raw['choices'][0];usage=raw.get('usage') or {};details=usage.get('completion_tokens_details') or {};final=ch.get('message',{}).get('content')
                    meta.update(finish_reason=ch.get('finish_reason'),prompt_tokens=usage.get('prompt_tokens'),completion_tokens=usage.get('completion_tokens'),reasoning_tokens=details.get('reasoning_tokens',usage.get('reasoning_tokens')))
                    if isinstance(final,str):
                        if self.key and len(self.key)>=8 and self.key in final:raise v8.ModelOutputError('credential in response; not saved')
                        meta['raw_final_content']=final[:500000];meta['raw_content_truncated_for_audit']=len(final)>500000
                    if ch.get('finish_reason')=='length':raise v8.ModelOutputError('completion truncated')
                    if ch.get('finish_reason') in {'content_filter','tool_calls','function_call'}:raise v8.ModelOutputError('unexpected finish reason')
                    obj=v8.decode_content(final);
                    if self.key and len(self.key)>=8 and self.key in j(obj):raise v8.ModelOutputError('credential in decoded response; not saved')
                    meta['timing']['json_parse_s']=round(time.monotonic()-b,4)
                    b=time.monotonic()
                    try:check(obj)
                    finally:meta['timing']['envelope_validation_s']=round(time.monotonic()-b,4)
                    cache_entry={'label':label,'response':copy.deepcopy(obj),'image_sources':image_meta};meta['status']='ok';success=True
                except error.HTTPError as e:
                    last='HTTP_'+str(e.code)
                    if e.code not in {429,500,502,503,504} or n==1:fatal=v8.TransportError(label+': '+last+'; check API/model/vision compatibility')
                except (error.URLError,TimeoutError,OSError) as e:
                    last='request timed out' if isinstance(e,TimeoutError) or isinstance(getattr(e,'reason',None),TimeoutError) else 'connection failed'
                    fatal=v8.TransportError(label+': '+last)
                except (v8.ModelOutputError,ValueError,KeyError,TypeError,IndexError,AttributeError) as e:
                    last=str(e)[:300];last=last.replace(self.key,'[REDACTED]') if self.key else last
                finally:
                    if not success:meta['error']=last or 'interrupted'
                    meta['duration_s']=round(time.monotonic()-t,4)
                    b=time.monotonic()
                    try:
                        with self.state_lock:
                            meta['timing']['checkpoint_lock_wait_s']=round(time.monotonic()-b,4)
                            if success:self.data['calls'][cache_key]=cache_entry
                            self.data['attempts'].append(meta)
                            b=time.monotonic();self.save()
                            meta['timing']['checkpoint_write_s']=round(time.monotonic()-b,4)
                            meta['end_s_this_session']=round(time.monotonic()-self.session_start,4)
                            self.last_end=time.monotonic()
                    finally:
                        self.progress.request_finished();self.progress.active()
                if success:return obj
                self.progress.notice('FAILED '+label+' | '+last)
                if fatal:raise fatal
            raise v8.ModelOutputError(label+': '+last)


    return FastProgress,FastClient


# ---- One pass from each planned scientific unit, no fabricated approval ----
FACT_GUIDE = """Return {"facts":[{"fact":{...},"origin":"paper_report|author_interpretation|method_definition","entities":[...]}]}.
Use ONLY these existing fact kinds/fields (omit missing optional fields):
material: name, material_class, formula
sample: name, sample_class
mixture: name
composition: sample, material, role, amount:{value,unit,basis}
preparation: action, sample, output_sample, inputs:[names], protocol, conditions
measurement: sample, property, value or value_text, unit, method, conditions
characterization: sample, method, property, conditions
observation: sample, property, description, method, value_text, conditions
mechanism: name, mechanism_type, description, related_samples:[names]
application: sample, application
definition: name, description
formula: name, formula, description, method
recipe: name, sample, components:[literal names], rows:[{subject,label,ratios:[numbers],basis}]
Every fact also needs kind and evidence:[{paragraph_id,quote}]. Conditions are [{name,value,unit}].
Every named subject/input/component in each fact needs a corresponding entity proposal:
{"mention":"exact fact name","canonical":"literal name in source","entity_type":"material|chemical|sample|device|intermediate|mixture|series","scope":"paper|local","reason":"brief reason","evidence":[{"paragraph_id":"...","quote":"..."}]}.
Omit entity evidence only if the exact fact quote supports it. Prefer explicit distinct sample names, not group phrases; avoid merging local unnamed intermediates. Do not guess missing identity, values, units, ratios, conditions or source attribution. Skip third-party results. For qualitative findings use observation, not invented numbers. Extract important facts first, especially measured properties, samples, compositions and preparation. Use exact contiguous quotes and no commentary. Be concise."""
def fresh_records(client,ctx,args,progress):
    jobs=partition_refs(ctx['units'],ctx['rows'],v7.PRIMARY,args.unit_chars)
    progress.stage('Text / single pass',len(jobs))
    allowed_all=set(v8.all_refs(ctx))
    def job(spec):
        uid,part,refs=spec
        label=f'fast-text:{uid}:{part}'
        allowed=set(refs)
        prompt=FACT_GUIDE+f'\nReturn at most {args.facts_per_task} high-value distinct facts. Source paragraphs:\n'+j(v8.source_paragraphs(ctx,refs))
        obj,err=yield (label,prompt,'facts',(),args.facts_per_task+4)
        records=[];rejected=[]
        if obj:
            for i,q in enumerate(obj['facts']):
                rid=uid.rsplit('-',1)[-1]+':f'+str(part*100+i+1).zfill(4)
                try:
                    require(isinstance(q,dict) and q.get('origin') in {'paper_report','author_interpretation','method_definition'} and q['origin'] in v8.ORIGINS,'invalid origin')
                    f=copy.deepcopy(q['fact'])
                    # Do not expand a failed quote to a whole paragraph in a single-pass mode.
                    require(isinstance(f,dict),'invalid fact')
                    for k in list(f):
                        if f[k] is None and k!='value':del f[k]
                    for e in f.get('evidence',[]):v8.locate(ctx,e,allowed)
                    f,ll=base.normalize(ctx,f,allowed)
                    proposals=copy.deepcopy(q.get('entities',[]))
                    require(isinstance(proposals,(list,dict)),'invalid entities')
                    for ep in proposals.values() if isinstance(proposals,dict) else proposals:
                        if isinstance(ep,dict):
                            for e in ep.get('evidence',[]):v8.locate(ctx,e,allowed)
                    r={'id':rid,'unit_id':uid,'raw':q['fact'],'fact':f,'locs':ll,'origin':q['origin'],'status':'supported',
                       'reason':'Single-pass model extraction; not independently verified.','normalizations':[],
                       'reviews':[],'visual_status':'not_applicable','changed_semantics':False,'changed_evidence':False}
                    r['bindings']=base.adapt_entities(ctx,r,f,ll,proposals,allowed,{})
                    v81.as_observation(r);r['fact'],r['locs']=base.normalize(ctx,r['fact'],allowed)
                    require(v81.eligible(r),'not graph eligible')
                    records.append(r)
                except (ValueError,TypeError,KeyError,AttributeError,IndexError) as e:
                    rejected.append({'id':rid,'reason':str(e),'raw':q})
        progress.tick()
        return records,{'unit_id':uid,'part':part,'paragraph_refs':refs,'returned':len(obj['facts']) if obj else 0,'admitted':len(records),'error':err,'rejected':rejected}
    rs=[];logs=[]
    for records,log in base.ordered_requests(client,jobs,job):
        rs.extend(records);logs.append(log)
    require(len({r['id'] for r in rs})==len(rs),'duplicate candidate ID')
    require(rs,'No graph-eligible text facts; checkpoint retained; no empty success.')
    return rs,logs

def blank_prior(ctx,client):
    # Neutral bootstrap container for the existing graph builder, not an old
    # independently verified extraction. No prior admission claims.
    return {'document_id':ctx['doc'],'source_md_sha256':ctx['sha'],'planner_file_sha256':ctx['plan_hashes'],
            'extractor_version':VERSION+'-one-pass-bootstrap','model':client.model,'real_llm_called':True,
            'baseline_extractor':None,'baseline_model_call_count':0,'baseline_admitted_fact_ids':[],
            'facts':[],'accepted_replacements':{},'active_facts':[],'admitted_fact_ids':[],'graph_mapping':{},
            'repair_log':{},'merged_preparation_records':{},'crosscheck_findings':[],'visual_tasks':[],
            'visual_observations':[],'model_calls':{},'attempts':[],'verification_summary':{},
            'graph_statistics':{},'limitations':['No independent text re-verification in fast mode.']}

def fast_visual(client,ctx,lib,args,progress):
    all_tasks=v81.visual_tasks(ctx,lib)
    tasks=all_tasks[:args.visual_limit];progress.stage('Visual / capped',len(tasks))
    def job(task):
        entry={'task':task,'status':'single_pass_not_independently_reviewed','invalid_candidates':[],'verified':[]}
        out=[]
        try:
            ims=[v81.render_page(lib,p) for p in task['pages']] if 'pages' in task else [lib.image_file(task['ref'])]
            require(all(ims),'visual source missing')
        except (ValueError,TypeError,KeyError,AttributeError,OSError) as e:
            entry['error']=str(e);progress.tick();return out,entry
        prompt='''Read ONLY this figure or table. At most four high-value observations. Use only visibly printed numeric labels or clear qualitative statements, no curve estimates. Return {"facts":[{"panel":"a or whole figure","page":1 or null,"bbox":[x0,y0,x1,y1],"subject":"literal visible subject","property":"...","description":"...","reading_mode":"exact_label|qualitative","value":number|string|null,"unit":string|null,"conditions":[]}],"limitations":"..."}. bbox is normalized to whole supplied page/image; include visible evidence and label. Qualitative value must be null. Do not guess. TASK: '''+j(task)
        obj,err=yield ('fast-figure:'+task['id'],prompt,'facts',ims,8)
        if err:entry['error']=err
        if obj:
            entry['extraction']=obj
            for i,raw in enumerate(obj['facts'][:4]):
                try:
                    q=base.normalize_visual(raw,task)
                    require(q['reading_mode'] in {'exact_label','qualitative'} and text(q.get('subject')),'ambiguous or estimated visual reading')
                    im=v81.render_page(lib,q['page'],q['bbox']) if 'pages' in task else lib.image_file(task['ref'])
                    src=copy.deepcopy(im['source']);src.update(figure=task.get('figure'),panel=q['panel'],proposed_bbox=q['bbox'])
                    if 'ref' in task:src['region_kind']='whole_source_image_with_proposed_bbox'
                    rid=task['id']+':'+str(i+1)
                    candidate={'id':rid,'fact':q,'source':src,'verdict':{'id':rid,'status':'supported','reason':'Single-pass visual extraction, region validated mechanically; not independent visual verification.'}}
                    # Internal admission flag retained for original builder. Explicitly
                    # do not describe this as independently verified in the review.
                    out.append(candidate)
                except (ValueError,TypeError,KeyError,AttributeError,OSError,IndexError) as e:
                    entry['invalid_candidates'].append({'candidate':i,'raw':raw,'error':str(e)})
        entry['single_pass_admitted']=len(out);progress.tick();return out,entry
    out=[];logs=[]
    for rr,ll in base.ordered_requests(client,tasks,job):out.extend(rr);logs.append(ll)
    return out,logs,[t['id'] for t in all_tasks[args.visual_limit:]]

# ---- Shared vocabulary: exact alias matching, capped single-pass classification ----
def fast_classify(client,kg,original,args,progress):
    voc=copy.deepcopy(original);refs=list(base.vocab_fields(kg));groups=defaultdict(set)
    for _,_,cat,raw in refs:groups[cat].add(raw)
    mapped={};pending=[];log=[];jobs=[]
    progress.stage('Vocabulary / reuse',sum(len(v) for v in groups.values()))
    for cat,raws in sorted(groups.items()):
        terms=voc['categories'].setdefault(cat,[])
        for raw in sorted(raws):
            hits=base.term_lookup(terms,raw)
            if len(hits)==1:mapped[cat,raw]=hits[0]['id'];progress.tick()
        # Prefer frequent labels, not unique long free-text descriptions.
        freq=Counter(raw for _,_,c,raw in refs if c==cat)
        unseen=sorted((r for r in raws if (cat,r) not in mapped),key=lambda r:(-freq[r],len(r),r))
        if unseen:
            if args.no_vocab_llm or len(j(terms))>24000:
                for raw in unseen:pending.append({'category':cat,'raw':raw,'reason':'exact-only or catalog too large'});progress.tick()
                continue
            batch=unseen[:args.vocab_batch]
            jobs.append((cat,batch))
            for raw in unseen[args.vocab_batch:]:pending.append({'category':cat,'raw':raw,'reason':'per-category fast-mode cap'});progress.tick()
    exact_hits=len(mapped)
    def job(spec):
        cat,batch=spec
        ids={digest([cat,r])[:20]:r for r in batch}
        catalog=voc['categories'][cat]
        prompt='''Use an existing ID only for scientifically equivalent meaning; otherwise propose a distinct new category if clear. Do not merge merely related quantities. Return {"decisions":[{"id":"incoming id","action":"existing|new|uncertain","existing_id":"id or null","name":"new name or null","definition":"short definition or null","reason":"brief"}]}. Return concise JSON only.\nCategory: '''+cat+'\nExisting: '+j(catalog)+'\nIncoming: '+j(ids)
        obj,err=yield ('fast-vocab:'+cat,prompt,'decisions',(),len(ids)*2+4)
        return cat,ids,obj,err
    for cat,ids,obj,err in base.ordered_requests(client,jobs,job):
        log.append({'category':cat,'incoming':ids,'response':obj,'error':err,'independent_review':False})
        terms=voc['categories'][cat]
        rows=base.rows_by_id(obj,'decisions',set(ids)) if obj else {}
        for mid,raw in ids.items():
            try:
                d=rows.get(mid);require(isinstance(d,dict) and text(d.get('reason')),'no valid decision')
                if d.get('action')=='existing':
                    target=next((t for t in terms if t['id']==d.get('existing_id')),None);require(target is not None,'unknown ID')
                elif d.get('action')=='new':
                    name,definition=d.get('name'),d.get('definition')
                    require(text(name) and text(definition),'missing new term definition')
                    require(not base.term_lookup(terms,name),'new canonical collides; leave unresolved')
                    target={'id':cat+'_'+digest([cat,base.vocab_norm(name)])[:16],'name':name,'definition':definition,'aliases':[],'status':'automated_candidate','first_seen_paper':kg['document']['paper_id']}
                    require(not any(t['id']==target['id'] for t in terms),'ID collision')
                    require(not base.term_lookup(terms,raw),'raw alias collision')
                    terms.append(target)
                else:raise ValueError('uncertain category')
                require(not any(t['id']!=target['id'] for t in base.term_lookup(terms,raw)),'raw alias collision')
                if base.vocab_norm(raw)!=base.vocab_norm(target['name']) and raw not in target['aliases']:target['aliases'].append(raw);target['aliases'].sort()
                mapped[cat,raw]=target['id']
            except (ValueError,TypeError,KeyError,AttributeError) as e:
                pending.append({'category':cat,'raw':raw,'reason':str(e)})
            progress.tick()
    # Second exact-match pass can reuse aliases just registered in this session.
    for item,path,cat,raw in refs:
        hits=base.term_lookup(voc['categories'][cat],raw)
        if len(hits)==1:mapped[cat,raw]=hits[0]['id']
        if (cat,raw) in mapped:item.setdefault('classification_refs',{})[path]=mapped[cat,raw]
    pending=[q for q in pending if (q['category'],q['raw']) not in mapped]
    # Check that previously classified fields in a replay are not orphaned.
    ids={t['id'] for terms in voc['categories'].values() for t in terms}
    for item in kg['nodes']+kg['edges']:
        require(set(item.get('classification_refs',{}).values())<=ids,'classification references missing in shared vocabulary; preserve original audit snapshot')
    return voc,{'decisions':log,'unresolved':pending,'classified_field_count':sum((c,r) in mapped for _,_,c,r in refs),
        'total_fields':len(refs),'snapshot_sha256':digest(voc),'exact_term_hits_before_llm':exact_hits,
        'distinct_terms':sum(len(v) for v in groups.values()),'skipped':False,'independent_review':False}

# ---- Lightweight review, explicitly not exhaustive ----
def quick_review(client,kg,ctx,args,progress):
    by=base.validate_graph(kg,ctx)
    nodes=[n for n in kg['nodes'] if n.get('type')!='原文证据']
    evidence={n['index']:n for n in kg['nodes'] if n.get('type')=='原文证据'}
    supports=defaultdict(list)
    for e in kg['edges']:
        if e['type']=='支持' and e['from_index'] in evidence:supports[e['to_index']].append(e['from_index'])
    # Deterministic coverage across types, with quantitative and preparation
    # nodes first. The full graph still undergoes structural validation.
    groups=defaultdict(list)
    for n in nodes:groups[n['type']].append(n)
    order=['性能结果','制备事件','实验样品','表征事件']+sorted(set(groups)-{'性能结果','制备事件','实验样品','表征事件'})
    selected=[]
    for i in range(max((len(g) for g in groups.values()),default=0)):
        for cat in order:
            if i<len(groups[cat]) and len(selected)<args.audit_sample:selected.append(groups[cat][i])
        if len(selected)>=args.audit_sample:break
    progress.stage('Final / sample review',1 if selected else 0)
    issues=[];obj=None;err=None;ack=set()
    if selected and client.remaining()>=8:
        payload=[]
        for n in selected:
            compact={k:v for k,v in n.items() if k not in {'classification_refs','source_fact_ids','aliases','evidence_refs'}}
            payload.append({'id':n['index'],'node':compact,'evidence':[{'id':e,'excerpt':evidence[e].get('excerpt','')[:900]} for e in supports[n['index']][:2]]})
        prompt='''Review only these sampled nodes and attached source excerpts. Flag obvious wrong values, attribution or evidence mismatch; do not infer unseen facts. Return {"decisions":[{"id":"node index","status":"supported|uncertain|unsupported","reason":"brief"}]}. Return concise JSON only. '''+j(payload)
        ids={n['index'] for n in selected}
        obj,err=base.try_ask(client,'fast-final-sample',prompt,'decisions',limit=len(ids)*2+4)
        rows=base.rows_by_id(obj,'decisions',ids) if obj else {}
        for nid,d in rows.items():
            if not base.valid_verdict(d):continue
            ack.add(nid)
            if d['status']!='supported':
                issues.append(v8.issue('fast_sample_'+d['status'],d['reason'],[],'medium','needs_targeted_recheck',related_node_indices=[nid]))
        progress.tick()
    elif selected:err='budget exhausted'
    issues.append(v8.issue('fast_review_limited','Full independent scientific audit omitted in fast mode; sampled review is not proof of whole-graph accuracy.',[],'medium','coverage_limit'))
    return {'graph_sha256':digest(kg),'complete':False,'mode':'fast_sample','global_items':len(nodes),'sample_selected':len(selected),'acknowledged':{'sample':len(ack)},'batch_count':int(obj is not None or err is not None),'response':obj,'error':err},issues


def builder_test(ctx,lib,args,root):
    from types import SimpleNamespace
    import inspect
    path=root/'outputs'/'normalized_v91'/ctx['doc']/'extraction_audit.json'
    require(path.is_file(),'builder test needs an existing V9.1 audit (use --paper 267)')
    prior=plan.read_json(path)
    require(prior.get('document_id')==ctx['doc'] and prior.get('source_md_sha256')==ctx['sha'] and prior.get('planner_file_sha256')==ctx['plan_hashes'],'builder test source mismatch')
    records,_=base.replay(ctx,prior)
    chosen=[]
    # Exercise several fact kinds without claiming a new scientific extraction.
    kinds=set()
    for r in records:
        if v81.eligible(r) and r['fact']['kind'] not in kinds:
            q=copy.deepcopy(r);q.pop('graph_index',None);q.pop('prior_admitted',None)
            q.update(reviews=[],reason='Builder compatibility fixture only; no new verification.')
            chosen.append(q);kinds.add(q['fact']['kind'])
    require(chosen,'no eligible local fixture records')
    class OfflineClient:
        model=prior['model'];data={'calls':{},'attempts':[]};url='';key='';real_llm_called=False
        def ask(self,*a,**k):raise RuntimeError('builder attempted an LLM request during offline test')
    client=OfflineClient();client.args=args
    bootstrap=blank_prior(ctx,client)
    bootstrap['real_llm_called']=False
    bootstrap['facts']=copy.deepcopy(chosen)
    inspect.signature(v81.build_outputs).bind(ctx,lib,client,args,bootstrap,chosen,{}, {},[],[])
    kg,review,audit=v81.build_outputs(ctx,lib,client,args,bootstrap,chosen,{}, {},[],[])
    require(kg.get('schema_version')==SCHEMA,'builder schema mismatch')
    base.validate_graph(kg,ctx)
    require(kg['nodes'],'builder returned no nodes')
    print('LOCAL BUILDER COMPATIBILITY PASS:',len(chosen),'fixture records;',len(kg['nodes']),'nodes;',len(kg['edges']),'edges; NO LLM / NO PUBLICATION')


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--paper');p.add_argument('--root',default='.');p.add_argument('--execute',action='store_true')
    p.add_argument('--self-test',action='store_true');p.add_argument('--dependency-test',action='store_true');p.add_argument('--builder-test',action='store_true')
    p.add_argument('--workers',type=int,choices=(1,2,3),default=3)
    p.add_argument('--budget-minutes',type=float,default=30)
    p.add_argument('--max-tokens',type=int,default=8192);p.add_argument('--timeout',type=int,default=100)
    p.add_argument('--unit-chars',type=int,default=3500);p.add_argument('--facts-per-task',type=int,default=18)
    p.add_argument('--visual-limit',type=int,default=3);p.add_argument('--no-vision',action='store_true');p.add_argument('--pdf')
    p.add_argument('--vocab-batch',type=int,default=12);p.add_argument('--no-vocab-llm',action='store_true')
    p.add_argument('--audit-sample',type=int,default=12);p.add_argument('--reuse-v91',action='store_true',help='Reuse same-paper V9.1 graph and audit; not a fresh benchmark')
    p.add_argument('--ask-key',action='store_true');p.add_argument('--fresh',action='store_true',help='Ignore old graph results; not existing V9.2 checkpoint')
    args=p.parse_args()
    if args.self_test:
        if args.execute:p.error('self-test cannot execute')
        policy_test();return
    load_dependencies()
    if args.dependency_test:
        require(not args.execute,'dependency-test cannot execute');base.self_test();return
    require(args.paper and args.paper.isdigit() and 1<=len(args.paper)<=3,'--paper must be 1-3 digits')
    require(5<=args.budget_minutes<=180 and 30<=args.timeout<=300 and 2048<=args.max_tokens<=16384 and 800<=args.unit_chars<=12000 and 4<=args.facts_per_task<=40 and 0<=args.visual_limit<=20 and 1<=args.vocab_batch<=24 and 0<=args.audit_sample<=24,'bad options')
    require(not(args.fresh and args.reuse_v91),'fresh/reuse conflict')
    # Preserve older builder/client option contracts.
    args.max_token_ceiling=args.max_tokens;args.batch_size=8;args.entity_batch=12;args.repair_batch=4;args.visual_batch=4
    args.max_audit_chars=28000;args.final_detail='risk';args.no_final_sweep=False;args.no_vocab=False;args.reuse_audit=None
    if args.no_vision:args.visual_limit=0
    root=Path(args.root).resolve();ctx=v7.load_context(root,args.paper.zfill(3))
    lib=v8.EvidenceLibrary(ctx,args.pdf,enabled=bool(args.visual_limit))
    if args.builder_test:
        require(not args.execute,'builder-test cannot execute');builder_test(ctx,lib,args,root);return
    dst=root/'outputs'/'normalized_v92_fast'/ctx['doc'];require(not dst.exists(),'V9.2 output already exists: '+str(dst))
    olddir=root/'outputs'/'normalized_v91'/ctx['doc'];old_a=olddir/'extraction_audit.json';old_g=olddir/'paper_kg.json';old_r=olddir/'paper_kg_review.json'
    prior=None;kg=None;review=None
    if args.reuse_v91:
        require(all(f.is_file() for f in (old_a,old_g,old_r)),'V9.1 graph/review/audit missing')
        prior=plan.read_json(old_a);kg=plan.read_json(old_g);review=plan.read_json(old_r)
        require(prior.get('document_id')==ctx['doc'] and prior.get('source_md_sha256')==ctx['sha'] and prior.get('planner_file_sha256')==ctx['plan_hashes'] and prior.get('real_llm_called') is True,'V9.1 source identity mismatch')
        require(prior.get('extractor_version')==base.VERSION and kg.get('extractor_version')==base.VERSION and kg.get('schema_version')==SCHEMA and kg['document']['paper_id']==ctx['doc'] and prior.get('final_graph_audit',{}).get('graph_sha256')==digest(kg),'V9.1 graph hash/schema mismatch')
        base.validate_graph(kg,ctx)
    vp=root/'config'/'controlled_vocabularies.json';voc=base.load_vocab(vp);voc_hash=sha(vp) if vp.is_file() else None
    # Restore any missing V9.1 category registry from the actual locally saved audit.
    # Never restore scientific facts or sample identities from another paper.
    seeds=sorted((root/'outputs'/'normalized_v91').glob('*/extraction_audit.json'))
    for seedpath in seeds:
        seed=plan.read_json(seedpath).get('controlled_vocabulary_snapshot')
        if isinstance(seed,dict) and seed.get('format')=='polylitkg-controlled-vocabulary-1':
            voc=seed_merge(voc,seed,base.vocab_norm)
    jobs=partition_refs(ctx['units'],ctx['rows'],v7.PRIMARY,args.unit_chars)
    print('PAPER:',ctx['doc'],'\nMODE:', 'reuse V9.1 graph' if prior else 'fresh single-pass text extraction','\nSCHEMA:',SCHEMA,'\nOUTPUT:',dst)
    print('TEXT TASKS:',0 if prior else len(jobs),'| VISUAL LIMIT:',0 if prior else args.visual_limit,'| VOCAB TERMS:',sum(len(v) for v in voc['categories'].values()),'| WORKERS:',args.workers,'| BUDGET:',args.budget_minutes,'min (soft)')
    print('Independent omission / full fact review / detailed graph audit: OFF; deterministic checks: ON')
    if not args.execute:print('DRY RUN: no LLM calls or project writes');return
    url,model,key=plan.connection_details();require(parse.urlsplit(url).scheme in {'http','https'} and parse.urlsplit(url).hostname and not parse.urlsplit(url).username and not parse.urlsplit(url).query,'invalid endpoint URL')
    if args.ask_key:key=getpass.getpass('API key (hidden): ')
    # Use the legacy signature builder for source and checkpoint compatibility.
    sig=v8.source_signature(ctx,lib,old_a if prior else None,args)
    sig.update(v9_version=VERSION,v9_script_sha=sha(__file__),v91_script_sha=sha(base.__file__),v81_script_sha=sha(v81.__file__),model=model,endpoint=url,vocab_sha=voc_hash,vocab_snapshot_sha=digest(voc),options={k:getattr(args,k) for k in ('workers','budget_minutes','timeout','max_tokens','unit_chars','facts_per_task','visual_limit','vocab_batch','no_vocab_llm','audit_sample','reuse_v91')})
    if prior:sig['reuse_hashes']=[sha(f) for f in (old_a,old_g,old_r)]
    cp=ctx['base']/'.extract_v92_fast_checkpoint.json'
    FastProgress,FastClient=make_classes()
    with base.vocab_lock(cp),FastProgress(args.budget_minutes*60) as progress:
        client=FastClient(cp,sig,args,(url,model,key),progress=progress)
        windows=[progress.start+x for x in budget_windows(args.budget_minutes*60)]
        issues=[];textlog=[];omitted_visual=[]
        if prior:
            kg=copy.deepcopy(kg);review=copy.deepcopy(review);audit=copy.deepcopy(prior)
            audit['reused_performance']=prior.get('performance');audit['reused_from']={'version':base.VERSION,'audit_sha256':sha(old_a),'graph_sha256':digest(kg)}
            # Preserve existing review issues and graph facts; new fast audit does not
            # invalidate completed earlier independent checks.
        else:
            client.stage_deadline=windows[0]
            rs,textlog=fresh_records(client,ctx,args,progress)
            client.stage_deadline=windows[1]
            visual,vlog,omitted_visual=fast_visual(client,ctx,lib,args,progress) if args.visual_limit else ([],[],[t['id'] for t in v81.visual_tasks(ctx,lib)])
            progress.stage('Build / validate',1)
            # Existing builder is the sole owner of graph serialization and IDs.
            with client.timed('graph_build_and_validation'):
                bootstrap=blank_prior(ctx,client);bootstrap['facts']=copy.deepcopy(rs)
                kg,review,audit=v81.build_outputs(ctx,lib,client,args,bootstrap,rs,{}, {},visual,vlog)
            require(kg.get('schema_version')==SCHEMA,'builder changed schema')
            base.validate_graph(kg,ctx);progress.tick()
            for log in textlog:
                if log['error'] or log['rejected'] or not log['admitted']:
                    issues.append(v8.issue('fast_text_partial',f"{log['unit_id']} part {log['part']}: admitted {log['admitted']}; rejected {len(log['rejected'])}; error {log['error']}",log['paragraph_refs'],'medium','coverage_limit'))
            if omitted_visual:issues.append(v8.issue('fast_visual_cap',f'{len(omitted_visual)} visual tasks not selected by fast budget.',[],'low','coverage_limit'))
            review['verification_summary']['visual_tasks_reviewed']=0
            review['verification_summary']['fast_text_independently_reviewed']=False
            planned_refs={p for t in textlog for p in t['paragraph_refs']}
            completed_refs={p for t in textlog if not t['error'] for p in t['paragraph_refs']}
            review['verification_summary']['fast_text_task_paragraph_coverage']={'planned':len(planned_refs),'request_completed':len(completed_refs),'note':'Request completion is not scientific recall.'}
        kg['extractor_version']=VERSION
        client.stage_deadline=windows[2]
        vnew,vlog2=fast_classify(client,kg,voc,args,progress)
        if vlog2['unresolved']:issues.append(v8.issue('classification_incomplete',f"{len(vlog2['unresolved'])} unresolved terms in fast mode.",[],'medium','coverage_limit'))
        kg=json.loads(j(kg));base.validate_graph(kg,ctx)
        client.stage_deadline=windows[3]
        fa,extra=quick_review(client,kg,ctx,args,progress)
        require(fa['graph_sha256']==digest(kg),'graph changed after review')
        review['issues']=v7.assign_issue_ids(review.get('issues',[])+issues+extra,ctx['paper'])
        vs=review['verification_summary'];vs['production_import_ready']=False
        vs['controlled_vocabulary']={k:vlog2[k] for k in ('classified_field_count','total_fields','snapshot_sha256','skipped','distinct_terms','exact_term_hits_before_llm')}
        vs['final_semantic_sweep']={k:v for k,v in fa.items() if k!='response'}
        vs['fast_mode']={'single_pass_text':not bool(prior),'visual_independent_review':False if not prior else 'preserved prior','partial_text_tasks':sum(bool(x['error'] or x['rejected'] or not x['admitted']) for x in textlog),'planned_text_tasks':len(textlog),'omitted_visual_tasks':omitted_visual,'budget_minutes':args.budget_minutes,'exhaustive_scientific_review':False}
        review['overall_status']='v92_fast_pilot_candidate_not_production_accepted'
        audit.update(extractor_version=VERSION,controlled_vocabulary=vlog2,controlled_vocabulary_snapshot=vnew,final_graph_audit=fa,model_calls=client.data['calls'],attempts=client.data['attempts'],performance=base.performance(client),verification_summary=vs,fast_text_tasks=textlog,fast_visual_omitted=omitted_visual,budget_skipped_requests=client.skipped)
        audit.setdefault('limitations',[]).extend(['V9.2 fast pilot sacrifices scientific recall and independent verification. Supported internal admission is not independent verification.','Budget is soft: socket timeout is not a strict end-to-end deadline; preflight, planner and final writes are not bounded by the HTTP budget.','Unknown or capped terms remain unresolved; new model labels are candidate categories.'])
        require(sha(ctx['md_file'])==ctx['sha'],'MD changed during execution')
        if lib.pdf:require(sha(lib.pdf)==lib.file_hash,'PDF changed during execution')
        if prior:require([sha(f) for f in (old_a,old_g,old_r)]==sig['reuse_hashes'],'reused files changed')
        require(not dst.exists(),'output appeared during execution')
        progress.stage('Publish / candidate',1)
        with base.vocab_lock(vp):
            require((sha(vp) if vp.is_file() else None)==voc_hash,'shared vocabulary changed; checkpoint retained')
            v8.publish(dst,kg,review,audit)
            v8.atomic(vp,vnew)
        cp.unlink(missing_ok=True);progress.tick()
        progress.notice('V9.2 FAST CANDIDATE COMPLETE: '+str(len(kg['nodes'])+1)+' nodes; '+str(len(kg['edges']))+' edges')
        progress.notice('OUTPUT: '+str(dst))
        progress.notice('FINAL FULL SWEEP COMPLETE: False | STRUCTURE: PASSED | PRODUCTION IMPORT READY: False')

if __name__=='__main__':
    try:main()
    except KeyboardInterrupt:print('\nINTERRUPTED; checkpoint retained if created.',file=sys.stderr);sys.exit(130)
    except Exception as e:print('\nERROR:',str(e),file=sys.stderr);sys.exit(1)
