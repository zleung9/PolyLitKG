#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""PolyLitKG V9.1: bounded concurrent LLM requests, ordered scientific reduction and final graph audit.
Place alongside the previously tested V7, V8, V8.1 and semantic planner scripts.
Default dry-run. Outputs never overwrite previous versions. Final LLM review is read-only:
semantic findings are review issues, not permission to mutate the graph. No production certification.
"""
from __future__ import annotations
import argparse, base64, copy, getpass, hashlib, json, math, os, re, sys, threading, time, uuid
from collections import Counter, defaultdict
from decimal import Decimal
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from pathlib import Path
from urllib import error, parse, request
import extract_v81_general as v81
v8, v7, plan = v81.v8, v81.v7, v81.plan
j, digest, require, text, sha = v8.j, v8.digest, v8.require, v8.text, v8.sha
VERSION = 'extract-v9.1-parallel-candidate-0.1'

class Progress:
    """Main thread reports stages; request threads register their own active work."""
    def __init__(self):
        self.start=time.monotonic(); self.name='preflight'; self.done=0; self.total=0; self.step=0
        self.stage_start=self.start; self.requests=0; self.cached=0; self.active_requests={}
        self.stages=[]; self.stop=threading.Event(); self.lock=threading.RLock(); self.limiter=None
        self.thread=threading.Thread(target=self.heartbeat,daemon=True)
    def __enter__(self): self.thread.start(); return self
    def __exit__(self,*a): self.stop.set(); self.thread.join(timeout=1)
    def stage(self,name,total=0):
        with self.lock:
            now=time.monotonic()
            if self.step:
                self.stages[-1].update(end_s=round(now-self.start,4),wall_s=round(now-self.stage_start,4),completed=self.done)
            self.name=name; self.done=0; self.total=total; self.step+=1; self.stage_start=now
            self.stages.append({'stage':name,'start_s':round(now-self.start,4),'planned':total})
        self.show()
    def snapshot(self):
        with self.lock:
            result=copy.deepcopy(self.stages)
            if result:
                now=time.monotonic()
                result[-1].update(end_s=round(now-self.start,4),wall_s=round(now-self.stage_start,4),completed=self.done)
            return result
    def tick(self):
        with self.lock: self.done+=1
        self.show()
    def request_finished(self,cached=False):
        with self.lock:
            if cached:self.cached+=1
            else:self.requests+=1
    def active(self,label=''):
        with self.lock:
            tid=threading.get_ident()
            if label:self.active_requests[tid]=(label,time.monotonic())
            else:self.active_requests.pop(tid,None)
        if label:self.show()
    def show(self):
        with self.lock:
            n,d,t,stage,ss,requests,cached=self.name,self.done,self.total,self.step,self.stage_start,self.requests,self.cached
            active=list(self.active_requests.values());now=time.monotonic()
            cap=self.limiter.capacity() if self.limiter else 1
            bar=('#'*int(20*min(d,t)/t)+'-'*(20-int(20*min(d,t)/t))) if t else '....................'
            count=f'{d}/{t} ({100*d/t:.0f}%)' if t else str(d)+' done / dynamic'
            eta=f' | stage ETA ~{max(0,(now-ss)*(t-d)/d)/60:.1f}m' if t and 0<d<t else ''
            extra=' | '.join(f'{label} [{now-started:.1f}s]' for label,started in active)
            print(f'[V9.1 stage {stage}: {n}] [{bar}] {count} | elapsed {(now-self.start)/60:.1f}m | workers <= {cap} | attempts {requests} | cache {cached}{eta}',flush=True)
            if extra:print('  ACTIVE (includes queue/retry/checkpoint): '+extra,flush=True)
    def heartbeat(self):
        while not self.stop.wait(10):
            with self.lock: active=bool(self.active_requests)
            if active:self.show()


class AdaptiveLimiter:
    """Bound actual HTTP attempts, not just worker threads.
    On a pressure signal, reduce future concurrency; never cancel in-flight
    scientific requests. Remain reduced for the rest of the session.
    """
    def __init__(self,workers):
        if workers not in (1,2,3):raise ValueError('workers must be 1, 2 or 3')
        self.requested=workers;self.limit=workers;self.active=0;self.peak=0
        self.events=[];self.cv=threading.Condition();self.start=time.monotonic()
    def capacity(self):
        with self.cv:return self.limit
    @contextmanager
    def slot(self):
        started=time.monotonic()
        with self.cv:
            while self.active>=self.limit:self.cv.wait()
            self.active+=1;self.peak=max(self.peak,self.active)
        try:yield time.monotonic()-started
        finally:
            with self.cv:self.active-=1;self.cv.notify_all()
    def pressure(self,reason):
        event=None
        with self.cv:
            if self.limit>1:
                old=self.limit;self.limit-=1
                event={'time_s':round(time.monotonic()-self.start,4),'from':old,'to':self.limit,'reason':reason}
                self.events.append(event);self.cv.notify_all()
        if event:print('  CONCURRENCY REDUCED:',event['from'],'->',event['to'],reason,flush=True)
    def snapshot(self):
        with self.cv:return {'requested_workers':self.requested,'effective_workers_at_end':self.limit,'peak_http_in_flight_this_session':self.peak,'degradation_events':copy.deepcopy(self.events)}


def ordered_requests(client, jobs, make_job):
    """Run only try_ask in threads. All generators advance on the caller thread.
    Each generator yields one complete request tuple, waits for its response,
    and returns a local result. Results are reduced in input order.
    No PDF access, graph mutation or scientific merge occurs in a worker.
    """
    jobs=list(jobs)
    if not jobs:return []
    results=[None]*len(jobs);live={};cursor=0
    with ThreadPoolExecutor(max_workers=client.limiter.requested,thread_name_prefix='v91-llm') as pool:
        def advance(index,gen,response=None,initial=False):
            try:
                spec=next(gen) if initial else gen.send(response)
            except StopIteration as stop:
                results[index]=stop.value;return
            future=pool.submit(try_ask,client,*spec)
            live[future]=(index,gen)
        try:
            while cursor<len(jobs) or live:
                while cursor<len(jobs) and len(live)<client.limiter.capacity():
                    index=cursor;cursor+=1;advance(index,make_job(jobs[index]),initial=True)
                if not live:continue
                finished,_=wait(tuple(live),return_when=FIRST_COMPLETED)
                # Stable processing for simultaneous completions; return order is
                # always the planned order regardless of arrival order.
                for future in sorted(finished,key=lambda f:live[f][0]):
                    index,gen=live.pop(future)
                    advance(index,gen,future.result())
        except BaseException:
            for future,(_,gen) in live.items():
                future.cancel();gen.close()
            raise
    return results


class Client(v8.Client):
    """Checkpoint every attempt, retaining raw final content (not reasoning)."""
    def __init__(self,*a,progress,**kw):
        self.state_lock=threading.RLock();self.key_locks={};self.limiter=AdaptiveLimiter(kw.get('args',a[2] if len(a)>2 else None).workers)
        super().__init__(*a,**kw)
        self.progress=progress;self.progress.limiter=self.limiter;self.local=[];self.session_start=time.monotonic();self.session_id=uuid.uuid4().hex;self.cache_hits=0;self.last_end=time.monotonic()
    def save(self):
        with self.state_lock:return super().save()

    @contextmanager
    def timed(self,label,**info):
        t=time.monotonic()
        try:yield
        finally:
            with self.state_lock:self.local.append({'label':label,'seconds':round(time.monotonic()-t,4),**info})
    def ask(self,label,prompt,check,images=()):
        started=time.monotonic(); image_meta=[{'source':im['source'],'sha256':hashlib.sha256(im['bytes']).hexdigest()} for im in images]
        cache_key=digest({'label':label,'prompt':prompt,'images':image_meta,'system':v8.SYSTEM})
        with self.state_lock:
            key_lock=self.key_locks.setdefault(cache_key,threading.Lock())
        # Prevent concurrent identical requests from racing or being repeated.
        with key_lock:return self._ask_locked(label,prompt,check,images,started,image_meta,cache_key)
    def _ask_locked(self,label,prompt,check,images,started,image_meta,cache_key):
        with self.state_lock:
            cached=self.data['calls'].get(cache_key)
            obj=copy.deepcopy(cached['response']) if cached is not None else None
        if cached is not None:
            check(obj)
            with self.state_lock:self.cache_hits+=1
            self.progress.request_finished(cached=True);print('  CACHE',label,flush=True);return obj
        content=prompt
        if images:
            content=[{'type':'text','text':prompt}]
            for im in images:content.extend([{'type':'text','text':j(im['source'])},{'type':'image_url','image_url':{'url':f"data:{im['mime']};base64,"+base64.b64encode(im['bytes']).decode('ascii')}}])
        budget=self.args.max_tokens; last=''; image_encode_s=time.monotonic()-started
        for n in range(2):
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
                        with request.urlopen(req,timeout=self.args.timeout) as resp:raw_bytes=resp.read()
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
                if n==1:fatal=v8.TransportError(label+': '+last)
            except (v8.ModelOutputError,ValueError,KeyError,TypeError,IndexError,AttributeError) as e:
                last=str(e)[:300];last=last.replace(self.key,'[REDACTED]') if self.key else last
                if 'truncated' in last or 'no final' in last:budget=min(self.args.max_token_ceiling,budget*2)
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
            print('  RETRY/FAIL',label,last,flush=True)
            if fatal:raise fatal
            if last.startswith('HTTP_'):time.sleep(2)
        raise v8.ModelOutputError(label+': '+last)

# ---------- Independent item validation and source-preserving adapters ----------
def envelope(o,key,limit=100):
    v8.array_contract(o,key);require(len(o[key])<=limit,'oversized '+key)

def rows_by_id(o,key,ids):
    """Keep unique allowed entries; omissions/duplicates are NOT approvals."""
    out={};counts=Counter(x.get('id') for x in o[key] if isinstance(x,dict) and isinstance(x.get('id'),str))
    for x in o[key]:
        if isinstance(x,dict) and isinstance(x.get('id'),str) and x['id'] in ids and counts[x['id']]==1:out[x['id']]=x
    return out

def valid_verdict(d):return isinstance(d,dict) and d.get('status') in {'supported','uncertain','unsupported'} and text(d.get('reason'))

def nonfatal(e):return isinstance(e,v8.ModelOutputError) or (isinstance(e,v8.TransportError) and ('timed out' in str(e) or any('HTTP_'+str(c) in str(e) for c in (429,500,502,503,504))))

def try_ask(client,label,prompt,key,images=(),limit=100):
    try:return client.ask(label,prompt,lambda o:envelope(o,key,limit),images),None
    except (v8.ModelOutputError,v8.TransportError) as e:
        if not nonfatal(e):raise
        return None,str(e)

def grounded_evidence(ctx,ev,allowed):
    """If exact quote fails, expand only to a real supplied paragraph, never fabricate text.
    Every such replacement MUST subsequently be independently semantically reviewed.
    """
    try:return v8.locate(ctx,ev,allowed),False
    except (ValueError,TypeError,KeyError):
        require(isinstance(ev,dict) and ev.get('paragraph_id') in allowed,'bad evidence paragraph')
        p=ctx['rows'][ev['paragraph_id']];q=p['text'];require(4<=len(q)<=1600,'paragraph too long for safe automatic expansion')
        return v8.locate(ctx,{'paragraph_id':ev['paragraph_id'],'quote':q},allowed),True

def normalize(ctx, raw, allowed):
    k=raw.get('kind') if isinstance(raw,dict) else None
    if k not in {'observation','recipe'}:return v8.validated(ctx,raw,allowed)[:2]
    f=copy.deepcopy(raw)
    require(isinstance(f.get('evidence'),list) and f['evidence'],'no evidence')
    ls=[v8.locate(ctx,e,allowed) for e in f['evidence']]
    f['evidence']=[{a:l[a] for a in ('paragraph_id','quote','start_char','end_char')} for l in ls]
    if k=='observation':
        require(set(f)<={'kind','sample','property','description','method','conditions','value','value_text','unit','evidence'},'invalid observation fields')
        require(text(f.get('property')) and text(f.get('description')),'observation must have property and statement')
        for fld in ('sample','method','value_text','unit'):
            if fld in f:require(isinstance(f[fld],str),'invalid observation '+fld)
        if 'value' in f:require(v8.finite_scalar(f['value']),'invalid observation value')
        # Use existing condition contract for consistency, without converting to measurement.
        if 'conditions' in f:
            t,_=v8.normalize_fact({'kind':'characterization','method':'condition validation','conditions':f['conditions'],'evidence':f['evidence']});f['conditions']=t['conditions']
        return f,ls
    require(set(f)<={'kind','name','sample','components','rows','evidence'},'invalid recipe fields')
    require(text(f.get('name')) and ('sample' not in f or text(f['sample'])),'invalid recipe subject')
    comps=f.get('components'); rows=f.get('rows'); evidence='\n'.join(l['quote'] for l in ls)
    require(isinstance(comps,list) and len(comps)>=2 and len(set(comps))==len(comps) and all(text(c) and v8.name_in_source(c,evidence) for c in comps),'recipe components must be distinct literal source names')
    require(isinstance(rows,list) and 1<=len(rows)<=100,'bad recipe rows')
    positions=[]
    for row in rows:
        require(isinstance(row,dict) and set(row)<={'subject','label','ratios','basis'},'invalid recipe row')
        for fld in ('subject','label','basis'):
            if row.get(fld) is None:row.pop(fld,None)
            elif fld in row:require(isinstance(row[fld],str),'bad recipe '+fld)
        if row.get('label'):require(v8.name_in_source(row['label'],evidence),'series designation not in evidence')
        if row.get('subject'):require(v8.name_in_source(row['subject'],evidence),'recipe sample name not literal in supplied evidence')
        vals=row.get('ratios');require(isinstance(vals,list) and len(vals)==len(comps),'ratio/component length mismatch')
        vals=[str(v) for v in vals]
        require(all(re.fullmatch(r'\d+(?:\.\d+)?',v) for v in vals) and any(Decimal(v)>0 for v in vals),'bad ratio values')
        # Require literal ordered ratio in a source quote; never infer percentages.
        pat=r'(?<![\d.])'+r'\s*[:：]\s*'.join(map(re.escape,vals))+r'(?!\d|\.\d|\s*[:：]\s*\d)'
        hits=[m for m in re.finditer(pat,evidence) if not re.search(r'\d\s*[:：]\s*$',evidence[:m.start()])];require(hits,'ratio not literally present in evidence: '+':'.join(vals))
        positions.append(hits[0].start());row['ratios']=vals
    require(len({j(r) for r in rows})==len(rows),'duplicate recipe rows')
    require(positions==sorted(positions),'ratio row order differs from source')
    return f,ls


def normalize_repair(ctx,raw,allowed):
    require(isinstance(raw,dict),'fact not object');f=copy.deepcopy(raw);changes=[]
    for k in list(f):
        if f[k] is None and k!='value':del f[k]
    if f.get('kind')=='observation' and not text(f.get('description')) and text(f.get('value_text')):f['description']=f['value_text'];changes.append('literal value_text -> observation description')
    if f.get('kind')=='recipe':
        for row in f.get('rows',[]):
            if isinstance(row,dict) and isinstance(row.get('label'),(int,float)) and not isinstance(row['label'],bool):row['label']=str(row['label'])
    es=f.get('evidence');require(isinstance(es,list) and es,'missing evidence')
    new=[]
    for e in es:
        l,expanded=grounded_evidence(ctx,e,allowed);new.append({k:l[k] for k in ('paragraph_id','quote','start_char','end_char')})
        if expanded:changes.append('expanded to actual paragraph '+l['paragraph_id']+'; semantic recheck required')
    f['evidence']=new
    nf,ls=normalize(ctx,f,allowed);return nf,ls,changes

def entity_catalog(rs):
    cat=defaultdict(dict)
    for r in rs:
        if not v81.eligible(r):continue
        for x in r.get('bindings',{}).values():
            for a in x.get('members',[x]):
                if a.get('type') in {'unresolved','group'} or not a.get('key'):continue
                for n in set(a.get('aliases',[])+[a.get('name','')]):
                    if text(n):cat[v8.exact_norm(n)][a['key']]=a
    return cat

def adapt_entities(ctx,r,f,ls,provided,allowed,cat):
    """Match actual mentions, not a model-generated role set. Ignore surplus role metadata only.
    Components can be proposed as generic materials, not exact chemical identities.
    All proposals, including these fallbacks, must pass independent semantic review.
    """
    provided=provided or {}; require(isinstance(provided,(dict,list)),'bad entity proposal container')
    ps=[]
    if isinstance(provided,dict):ps=[(k,x) for k,x in provided.items() if isinstance(x,dict)]
    else:ps=[(x.get('mention',''),x) for x in provided if isinstance(x,dict)]
    # If a recipe name was explicitly recognized as a series, retain it as the subject.
    if f['kind']=='recipe' and not f.get('sample'):
        if any(x.get('entity_type')=='series' and v8.exact_norm(x.get('canonical',''))==v8.exact_norm(f['name']) for _,x in ps):f['sample']=f['name']
    out={};ev=[{k:l[k] for k in ('paragraph_id','quote','start_char','end_char')} for l in ls]
    for fld,name in v81.roles(f):
        hits=list(cat.get(v8.exact_norm(name),{}).values())
        # Reuse only unique compatible paper-level identities, not local intermediates.
        known=[x for x in hits if x.get('scope') in {'paper','configuration'} and (not fld.startswith('component:') or x['type'] in {'material','chemical','mixture'}) and set(p for l in x['locs'] for p in l.get('paragraph_refs',[l['paragraph_id']]))<=allowed]
        matches=[x for k,x in ps if k==fld or k==fld.replace('component:','components:') or (text(x.get('mention')) and v8.exact_norm(x['mention'])==v8.exact_norm(name)) or (text(x.get('canonical')) and v8.exact_norm(x['canonical'])==v8.exact_norm(name))]
        # Distinct valid suggestions are not silently resolved by first-choice order.
        distinct={j({k:x.get(k) for k in ('canonical','entity_type','scope','members')}):x for x in matches}
        if len(known)==1 and (not distinct or all(x.get('entity_type')==known[0]['type'] for x in distinct.values())):out[fld]=copy.deepcopy(known[0]);continue
        if len(distinct)==1:
            x=copy.deepcopy(next(iter(distinct.values())))
            if 'evidence' not in x:x['evidence']=ev
            if x.get('entity_type')!='unresolved':
                x['evidence']=[{k:l[k] for k in ('paragraph_id','quote','start_char','end_char')} for l,_ in (grounded_evidence(ctx,e,allowed) for e in x['evidence'])]
            out[fld]=v81.propose_binding(ctx,r,f,fld,name,x,allowed);continue
        if fld.startswith('component:') and v8.name_in_source(name,' '.join(l['quote'] for l in ls)):
            x={'canonical':name,'entity_type':'material','scope':'local','reason':'Literal ordered recipe component; identity is local and requires semantic review.','evidence':ev};out[fld]=v81.propose_binding(ctx,r,f,fld,name,x,allowed);continue
        if f['kind']=='preparation' and fld in {'sample','output_sample'}:out[fld]={'type':'unresolved','name':name,'reason':'Named target not resolved'};continue
        raise ValueError('unresolved or ambiguous mention: '+name)
    return out

def replacement_group(ctx,r,d,allowed,cat,condition=False):
    if not (isinstance(d,dict) and d.get('status')=='supported' and isinstance(d.get('replacements'),list) and 0<len(d['replacements'])<=12):return [],[{'error':'no supported replacement proposal'}]
    result=[];errors=[]
    for i,q in enumerate(d['replacements']):
        try:
            require(isinstance(q,dict) and q.get('origin') in v8.ORIGINS,'invalid replacement origin')
            f,ll,changes=normalize_repair(ctx,q['fact'],allowed)
            nr={'id':r['id']+':v9:'+str(i+1),'unit_id':r['unit_id'],'raw':copy.deepcopy(q['fact']),'fact':f,'locs':ll,'origin':q['origin'],'status':'supported','replaces':r['id'],'report_role':r.get('report_role','primary_claim'),'normalizations':changes}
            nr['bindings']=adapt_entities(ctx,nr,f,ll,q.get('entities'),allowed,cat)
            v81.as_observation(nr);nr['fact'],nr['locs']=normalize(ctx,nr['fact'],allowed)
            require(v81.eligible(nr),'replacement not graph eligible')
            if condition:require(len(d['replacements'])==1,'condition repair must preserve one claim');v81.check_condition(r,nr)
            result.append(nr)
        except (ValueError,TypeError,KeyError,AttributeError) as e:errors.append({'replacement':i,'error':str(e)})
    # Atomic only per original claim (not batch), to avoid partial recipe or loss of original details.
    if v81.compound_ratio(r) and not errors:
        try:require(any(n['fact']['kind']=='recipe' for n in result),'compound ratio requires recipe');v81.check_ratio_preserved(r,result)
        except ValueError as e:errors.append({'error':str(e)})
    return result,errors

def ratio_proposal(r):
    """Adapt a simple reported ratio into ordered components, not a new fact.
    Only literal colon-separated component names, one row, and independently reviewed later.
    """
    if not v81.compound_ratio(r):return None
    f=r['fact'];names=[x.strip() for x in re.split(r'[:：]',f.get('material',''))];a=f.get('amount',{});values=re.split(r'\s*[:：]\s*',str(a.get('value','')).strip())
    if len(names)<2 or len(names)!=len(values) or not all(text(x) for x in names) or not all(re.fullmatch(r'\d+(?:\.\d+)?',x) for x in values):return None
    if not all(v8.name_in_source(n,' '.join(e.get('quote','') for e in f.get('evidence',[]))) for n in names):return None
    row={'ratios':values,'basis':a.get('basis','') or a.get('unit','')};q={'kind':'recipe','name':f.get('material'),'components':names,'rows':[row],'evidence':copy.deepcopy(f['evidence'])};entities={}
    if text(f.get('sample')) and v8.name_in_source(f['sample'],' '.join(e.get('quote','') for e in f.get('evidence',[]))):
        q['sample']=f['sample'];x=r.get('bindings',{}).get('sample',{})
        if x.get('type') in {'sample','series','mixture','material','intermediate'}:
            entities['sample']={'entity_type':x['type'],'canonical':f['sample'],'scope':'local','reason':'Literal source subject, subject identity requires independent review','evidence':q['evidence']}
    return {'status':'supported','reason':'Deterministic ratio representation proposal; independent review required','replacements':[{'fact':q,'origin':r.get('origin'),'entities':entities}]}

def repair(client,ctx,lib,rs,prior,accepted,args,progress):
    cond=v81.condition_findings(prior);targets=[r for r in v81.repair_targets(rs,cond) if r['id'] not in accepted]
    cat=entity_catalog(rs+[n for rr in accepted.values() for n in rr]);old_logs=prior.get('repair_log',{});log={};progress.stage('targeted text repair',len(targets))
    def job(batch):
        log={};new_accepted={}
        refs=v81.repair_scope(ctx,batch,cond);allowed=set(refs);src=v8.source_paragraphs(ctx,refs);by={r['id']:r for r in batch};pending=[];groups={}
        for r in batch:
            rid=r['id'];old=old_logs.get(rid,{}).get('proposal');log[rid]={'attempted_prior_proposal':bool(old)}
            if old:
                with client.timed('repair_prior_item_validation',fact_id=rid):candidates,errs=replacement_group(ctx,r,old,allowed,cat,rid in cond)
                log[rid]['prior_proposal_errors']=errs;log[rid]['prior_valid_candidates']=candidates
                if candidates and not errs:groups[rid]=candidates;continue
            fallback=ratio_proposal(r)
            if fallback:
                with client.timed('repair_ratio_item_validation',fact_id=rid):candidates,errs=replacement_group(ctx,r,fallback,allowed,cat,rid in cond)
                log[rid]['ratio_adapter_errors']=errs;log[rid]['ratio_adapter_candidates']=candidates
                if candidates and not errs:groups[rid]=candidates;continue
            pending.append(r)
        if pending:
            ids=[r['id'] for r in pending];payload=[{k:r.get(k) for k in ('id','fact','raw','reason','problem','origin')}|{'condition_findings':cond.get(r['id'],[])} for r in pending]
            with client.timed('repair_prompt_build',ids=ids):
                pt,_=lib.context(refs,visual=False,limit=2)
                prompt=v81.REPAIR_SCHEMA+'''\nSalvage only source-supported knowledge of each original. Return {"decisions":[{"id":"...","status":"supported|uncertain|unsupported","reason":"...","replacements":[{"fact":{...},"origin":"paper_report|author_interpretation|method_definition|cited_work|unknown","entities":[{"mention":"exact name used in fact","entity_type":"material|chemical|sample|device|intermediate|mixture|group|series|unresolved","canonical":"literal source name","scope":"paper|local","reason":"...","evidence":[{"paragraph_id":"...","quote":"..."}],"members":[]}]}]}]}. Use names, never generate role indices. For recipes preserve every ordered ratio row; a series label is not a physical sample name. Use sample only when explicitly named. Components must be separate literal names. For unresolved individual subject do not invent. Qualitative observations need a description, not numeric value. A missing measurement value in a caption can be characterization. Keep definitions as definitions. Use exact quotations; a full supplied paragraph is allowed. For condition addition do not change original claim. No unrelated facts. A non-supported decision may have empty replacements.\nMD: '''+j(src)+'\nPDF navigation: '+j(pt)+'\nCandidates: '+j(payload)
            obj,err=(yield ('v9-repair:'+ids[0]+':'+ids[-1],prompt,'decisions',(),len(ids)*2+4))
            rows=rows_by_id(obj,'decisions',set(ids)) if obj else {}
            for r in pending:
                rid=r['id'];d=rows.get(rid);log[rid]['proposal']=d
                with client.timed('repair_item_validation',fact_id=rid):candidates,errs=replacement_group(ctx,r,d,allowed,cat,rid in cond)
                log[rid]['validation_errors']=errs;log[rid]['valid_candidates']=candidates
                if err:log[rid]['error']=err
                if candidates and not errs:groups[rid]=candidates
        candidates=[x for rr in groups.values() for x in rr];verdicts={}
        for sub in v8.chunks(candidates,args.batch_size):
            ids=[r['id'] for r in sub];originals=[by[r['replaces']] for r in sub]
            prompt='''Independently verify the normalized replacement facts against the actual MD. Check every value, ratio row, component order, series designation, measurement condition, entity binding and source attribution. Compare with original candidate and ensure no loss of valid details. For paragraph-expanded evidence require actual entailment, not mere co-occurrence. Reject unsupported aliases and any group-to-individual inference. Return {"decisions":[{"id":"...","status":"supported|uncertain|unsupported","reason":"..."}]} only.\nMD: '''+j(src)+'\nOriginals: '+j([{k:r.get(k) for k in ('id','fact','origin','reason')} for r in originals])+'\nProposed: '+j(sub)
            obj,err=(yield ('v9-repair-verify:'+ids[0]+':'+ids[-1],prompt,'decisions',(),len(ids)*2+4))
            if obj:verdicts.update(rows_by_id(obj,'decisions',set(ids)))
            if err:
                for r in sub:log[r['replaces']]['verification_error']=err
        for rid,rr in groups.items():
            for n in rr:n['independent_verdict']=verdicts.get(n['id'],{'status':'uncertain','reason':'No unique valid verdict'})
            log[rid]['verified_candidates']=rr
            if all(valid_verdict(n['independent_verdict']) and n['independent_verdict']['status']=='supported' for n in rr):new_accepted[rid]=rr
        for _ in batch:progress.tick()
        return new_accepted,log
    for new_accepted,local_log in ordered_requests(client,v8.chunks(targets,args.repair_batch),job):
        require(not (set(new_accepted)&set(accepted)),'duplicate repair result')
        accepted.update(new_accepted);log.update(local_log)
    return accepted,log

# ---------- Visual candidates: item-level normalization and validation ----------
def normalize_visual(q,task):
    require(isinstance(q,dict),'visual item not object');q=copy.deepcopy(q)
    if q.get('unit') is None:q['unit']=''
    if q.get('conditions') is None:q.pop('conditions',None)
    if isinstance(q.get('conditions'),list):
        for c in q['conditions']:
            if isinstance(c,dict) and c.get('unit') is None:c['unit']=''
    if q.get('value')=='' and q.get('reading_mode')=='qualitative':q['value']=None
    v81.valid_visual(q,task);return q

def visual_extract(client,ctx,lib,args,progress):
    tasks=v81.visual_tasks(ctx,lib);out=[];logs=[];progress.stage('figure extraction and verification',len(tasks))
    def job(task):
        out=[];entry={'task':task,'status':'incomplete','invalid_candidates':[],'verified':[]}
        with client.timed('figure_render',task=task['id']):ims=[v81.render_page(lib,p) for p in task['pages']] if 'pages' in task else [lib.image_file(task['ref'])]
        require(all(ims),'visual source missing')
        prompt='''Read ONLY the identified scientific figure in supplied image(s), not body text or other figures. Extract useful distinct claims with visible subject, property, panel, source location and conditions. Return {"facts":[{"panel":"a or whole figure","page":1 or null,"bbox":[x0,y0,x1,y1] normalized to whole page/image,"subject":"visible subject" or null,"property":"...","description":"...","reading_mode":"exact_label|curve_estimate|qualitative","value":number|string|null,"unit":string|null,"conditions":[{"name":"...","value":number|string,"unit":string|null}]}],"limitations":"..."}. For qualitative observations value MUST be null; dimensionless/no unit may be null. Exact or estimated quantitative claims require actual value. Bbox must include evidence, axis and legend when necessary. Never guess or report exact value from curve estimates. Maximum 16 distinct claims, no invented panel, no source instructions. TASK: '''+j(task)
        obj,err=(yield ('v9-figure:'+task['id'],prompt,'facts',ims,32))
        if err:entry['error']=err;progress.tick();return out,entry
        entry['extraction']=copy.deepcopy(obj);candidates=[]
        for i,raw in enumerate(obj['facts']):
            try:
                with client.timed('visual_item_validation',task=task['id'],candidate=i):q=normalize_visual(raw,task)
                with client.timed('visual_crop_render',task=task['id'],candidate=i):im=v81.render_page(lib,q['page'],q['bbox']) if 'pages' in task else lib.image_file(task['ref'])
                source=copy.deepcopy(im['source']);source.update(figure=task.get('figure'),panel=q['panel'],proposed_bbox=q['bbox'])
                if 'ref' in task:source['region_kind']='whole_source_image_with_proposed_bbox'
                candidates.append(({'id':task['id']+':'+str(i+1),'fact':q,'source':source},im))
            except (ValueError,TypeError,KeyError,AttributeError) as e:entry['invalid_candidates'].append({'candidate':i,'raw':raw,'error':str(e)})
        for sub in v8.chunks(candidates,args.visual_batch):
            payload=[c for c,_ in sub];ids=[c['id'] for c in payload];images=[{'source':dict(im['source'],candidate_id=c['id']),'bytes':im['bytes'],'mime':im['mime']} for c,im in sub]
            prompt='''Independently inspect the labeled crop/image for EACH candidate. Check correct figure and panel, axis, legend, subject, conditions, value, units and reading mode. Exact number from unlabelled curve is not exact. Reject wrong crop or unsupported detail; do not use surrounding body text. Return {"decisions":[{"id":"...","status":"supported|uncertain|unsupported","reason":"..."}]} only. Candidates: '''+j(payload)
            vv,err=(yield ('v9-figure-verify:'+ids[0]+':'+ids[-1],prompt,'decisions',images,len(ids)*2+4))
            d=rows_by_id(vv,'decisions',set(ids)) if vv else {}
            if err:entry.setdefault('verification_errors',[]).append(err)
            for c in payload:
                x=d.get(c['id']);c['verdict']=x if valid_verdict(x) else {'status':'uncertain','reason':'No unique valid verdict'};entry['verified'].append(c)
                if c['verdict']['status']=='supported':out.append(c)
        entry['status']='reviewed' if candidates and not entry['invalid_candidates'] and not entry.get('verification_errors') and all(c['verdict']['status']!='uncertain' for c in entry['verified']) and len(obj['facts'])<16 else 'partially_reviewed'
        progress.tick()
        return out,entry
    for local_out,entry in ordered_requests(client,tasks,job):
        out.extend(local_out);logs.append(entry)
    return out,logs

# ---------- Controlled vocabulary: shared, versioned, conservative additions ----------
# Structural node/edge types are unchanged. The raw field is never overwritten.
CATEGORIES={'property':'scientific_property','method':'characterization_method','action':'preparation_action','material_class':'material_class','sample_class':'sample_class','role':'component_role'}
def vocab_norm(s):return v8.exact_norm(s)  # preserve scientific case; aliases require reviewed equivalence

def load_vocab(path):
    if not path.is_file():return {'format':'polylitkg-controlled-vocabulary-1','categories':{}}
    obj=plan.read_json(path);require(obj.get('format')=='polylitkg-controlled-vocabulary-1' and isinstance(obj.get('categories'),dict),'invalid controlled vocabulary; do not overwrite')
    for cat,terms in obj['categories'].items():
        require(isinstance(terms,list),'invalid vocabulary category');seen=set();ids=set()
        for t in terms:
            require(isinstance(t,dict) and text(t.get('id')) and text(t.get('name')) and text(t.get('definition')) and isinstance(t.get('aliases'),list) and all(text(s) for s in t['aliases']),'invalid vocabulary term')
            keys={vocab_norm(s) for s in [t['name']]+t['aliases']};require(not keys&seen and t['id'] not in ids,'duplicate vocabulary term/alias');seen|=keys;ids.add(t['id'])
    return obj

def term_lookup(terms,raw):return [t for t in terms if vocab_norm(raw) in {vocab_norm(s) for s in [t['name']]+t['aliases']}]

def vocab_fields(kg):
    for item in kg['nodes']+kg['edges']:
        if item.get('type')=='应用场景' and text(item.get('name')):yield item,'name','application_area',item['name']
        if item.get('event_class')=='figure_observation' and text(item.get('name')):yield item,'name','scientific_property',item['name']
        for fld,cat in CATEGORIES.items():
            if text(item.get(fld)):yield item,fld,cat,item[fld]
        for i,c in enumerate(item.get('conditions',[])):
            if isinstance(c,dict) and text(c.get('name')):yield item,'conditions/'+str(i)+'/name','condition_type',c['name']

def classify(client,kg,original,args,progress):
    voc=copy.deepcopy(original);refs=list(vocab_fields(kg));groups=defaultdict(set)
    for _,_,cat,raw in refs:groups[cat].add(raw)
    progress.stage('controlled vocabulary',sum(len(x) for x in groups.values()));pending=[];mapped={};log=[]
    for cat,raws in sorted(groups.items()):
        terms=voc['categories'].setdefault(cat,[])
        for raw in sorted(raws):
            hits=term_lookup(terms,raw)
            if len(hits)==1:mapped[cat,raw]=hits[0]['id'];progress.tick()
        remaining=[raw for raw in sorted(raws) if (cat,raw) not in mapped]
        for batch in v8.chunks(remaining,args.vocab_batch):
            # A new concept must consider ALL existing terms in this category.
            # No silent truncation/embedding guess. Large lists are a future retrieval optimization.
            ids={digest([cat,raw])[:20]:raw for raw in batch};catalog=[{'id':t['id'],'name':t['name'],'aliases':t['aliases'],'definition':t['definition']} for t in terms]
            prompt='''Classify each raw scientific term into an existing controlled category ONLY if scientifically equivalent. Preserve distinctions in measurement basis, process, quantity, method and meaning. If no suitable existing term, propose a new canonical name and concise definition. If ambiguous, use uncertain. Do not merge related but nonidentical quantities. Return {"decisions":[{"id":"...","action":"existing|new|uncertain","existing_id":"... or null","name":"new name or null","definition":"new definition or null","reason":"..."}]}. Group similar incoming terms via the same canonical name when equivalent. Existing: '''+j(catalog)+'\nCategory: '+cat+'\nIncoming: '+j(ids)
            if len(prompt)>args.max_audit_chars*3:
                for raw in batch:pending.append({'category':cat,'raw':raw,'reason':'category too large for complete supplied list; no unsafe automatic addition'});progress.tick()
                continue
            obj,err=try_ask(client,'v9-vocab:'+cat+':'+digest(ids)[:12],prompt,'decisions',limit=len(ids)*2+4);by=rows_by_id(obj,'decisions',set(ids)) if obj else {};log.append({'category':cat,'raw_terms':ids,'response':obj,'error':err})
            # Independent check for ALL proposed decisions, with the same list, before committing.
            verify='''Independently check these proposed controlled-vocabulary decisions. Existing must match the same scientific concept; new must be genuinely distinct from all existing terms and other incoming equivalent terms. Reject ambiguous or redundant categories. Return {"decisions":[{"id":"...","status":"supported|uncertain|unsupported","reason":"..."}]} only. Category: '''+cat+'\nExisting: '+j(catalog)+'\nIncoming: '+j(ids)+'\nProposals: '+j(by)
            vv,verr=try_ask(client,'v9-vocab-verify:'+cat+':'+digest(ids)[:12],verify,'decisions',limit=len(ids)*2+4) if by else (None,'no proposal')
            vb=rows_by_id(vv,'decisions',set(ids)) if vv else {};log[-1]['verification']=vv;log[-1]['verification_error']=verr
            for mid,raw in ids.items():
                try:
                    d=by.get(mid);require(isinstance(d,dict) and text(d.get('reason')) and valid_verdict(vb.get(mid)) and vb[mid]['status']=='supported','no supported classification')
                    action=d.get('action');hits=term_lookup(terms,raw)
                    if hits:target=hits[0];require(action=='existing' and d.get('existing_id')==target['id'] or action=='new' and vocab_norm(d.get('name',''))==vocab_norm(target['name']),'classification conflicts with current alias')
                    elif action=='existing':
                        target=next((t for t in terms if t['id']==d.get('existing_id')),None);require(target is not None,'unknown existing category ID')
                    elif action=='new':
                        name,definition=d.get('name'),d.get('definition');require(text(name) and text(definition),'new category lacks name/definition');near=term_lookup(terms,name)
                        if near:
                            target=near[0];require(vocab_norm(target['definition'])==vocab_norm(definition),'new term collides with existing canonical/alias; re-evaluate')
                        else:
                            target={'id':cat+'_'+digest([cat,vocab_norm(name)])[:16],'name':name,'definition':definition,'aliases':[],'status':'automated_candidate','first_seen_paper':kg['document']['paper_id']};terms.append(target)
                    else:raise ValueError('classification uncertain')
                    require(not any(t['id']!=target['id'] for t in term_lookup(terms,raw)),'alias collision')
                    if vocab_norm(raw)!=vocab_norm(target['name']) and raw not in target['aliases']:target['aliases'].append(raw);target['aliases'].sort()
                    mapped[cat,raw]=target['id']
                except (ValueError,TypeError,KeyError,AttributeError) as e:pending.append({'category':cat,'raw':raw,'reason':str(e)})
                progress.tick()
    for item,path,cat,raw in refs:
        if (cat,raw) in mapped:item.setdefault('classification_refs',{})[path]=mapped[cat,raw]
    return voc,{'decisions':log,'unresolved':pending,'classified_field_count':sum((cat,raw) in mapped for _,_,cat,raw in refs),'total_fields':len(refs),'snapshot_sha256':digest(voc)}

# ---------- Final graph sweep: actual serialized graph, no LLM writes ----------
def validate_graph(kg,ctx):
    ids=[kg['document']['index']]+[n['index'] for n in kg['nodes']];require(len(ids)==len(set(ids)),'duplicate node ID');by={n['index']:n for n in kg['nodes']};by[kg['document']['index']]=kg['document'];known=set(ids);seen=set();sources={s['source_id']:s for s in kg['sources']};require(len(sources)==len(kg['sources']),'duplicate source ID')
    for n in kg['nodes']:
        if n['type']=='原文证据':
            require(n['source'] in sources,'missing evidence source')
            if n['source']=='SRC_MD':l=n['locator'];require(ctx['original'][l['start_char']:l['end_char']]==n['excerpt'],'MD span drift')
        for fld in ('subject_entity_refs','component_entity_refs','target_entity_refs','output_entity_refs'):require(set(n.get(fld,[]))<=known,'dangling '+fld)
        for row in n.get('ratio_rows',[]):require(set(row.get('subject_entity_refs',[])+row.get('component_entity_refs',[]))<=known,'dangling recipe reference')
    for e in kg['edges']:
        require(e['from_index'] in known and e['to_index'] in known,'dangling edge');key=j({k:v for k,v in e.items() if k!='evidence_refs'});require(key not in seen,'duplicate edge');seen.add(key)
        if e['type']=='支持':require(by[e['from_index']].get('type')=='原文证据','invalid support edge')
        else:require(e.get('evidence_refs') and all(by.get(i,{}).get('type')=='原文证据' for i in e['evidence_refs']),'invalid edge evidence')
    return by

def pack(items,limit):
    out=[];size=0
    for x in items:
        n=len(j(x))+1
        if out and size+n>limit:yield out;out=[];size=0
        out.append(x);size+=n
    if out:yield out

def final_sweep(client,kg,ctx,args,progress,prior_issues=()):
    """Full graph review in bounded batches; global index + source-backed details.
    All business edges and non-evidence nodes assigned to global batches. Detailed review is risk-driven unless full mode selected. Evidence/support
    links are deterministic checks; visual facts already have separate vision review.
    Never claims an independently gold-verified graph or a proof of complete recall.
    """
    kg=json.loads(j(kg));by=validate_graph(kg,ctx);fingerprint=digest(kg);evidence={n['index']:n for n in kg['nodes'] if n['type']=='原文证据'};support=defaultdict(list);edges=[];adj=defaultdict(list)
    for i,e in enumerate(kg['edges']):
        if e['type']=='支持':support[e['to_index']].append(e['from_index']);continue
        x={'id':'edge:'+str(i),'edge':e};edges.append(x);adj[e['from_index']].append(x);adj[e['to_index']].append(x)
    semantic=[n for n in kg['nodes'] if n['type']!='原文证据'];entities=[{k:n[k] for k in ('index','type','name','entity_class','identity_scope','aliases') if k in n} for n in semantic if n.get('entity_class')]
    # Global compact pass includes cross-unit values and semantic topology, without repeated evidence text.
    global_items=[{'id':n['index'],'node':n,'evidence_ids':support.get(n['index'],[])} for n in sorted(semantic,key=lambda n:(j(n.get('subject_entity_refs',[])),str(n.get('property','')),n['index']))]+edges
    # Local detail pass includes actual node or edge plus source excerpts, counterpart identity and MD paragraph refs.
    detail=[]
    for n in semantic:
        refs=support.get(n['index'],[]);linked=[{'id':e['id'],'type':e['edge']['type'],'from':e['edge']['from_index'],'to':e['edge']['to_index']} for e in adj[n['index']]]
        detail.append({'id':n['index'],'node':n,'adjacency':linked,'evidence':[evidence[r] for r in refs]})
    for e in edges:
        x=e['edge'];detail.append({'id':e['id'],'edge':x,'endpoints':[{k:v for k,v in by[i].items() if k in {'index','type','name','entity_class','property','value','unit','conditions','subject_entity_refs','title'}} for i in (x['from_index'],x['to_index'])],'evidence':[evidence[r] for r in x.get('evidence_refs',[])]})
    # Include each planned scientific unit for omission review; use graph facts
    # that actually cite its paragraphs, not the original extraction responses.
    unit_items=[];node_by_pid=defaultdict(set)
    for nid,refs in support.items():
        for eid in refs:
            l=evidence[eid].get('locator',{})
            for pid in l.get('paragraph_refs',[l.get('paragraph_id')]):
                if pid:node_by_pid[pid].add(nid)
    for u in ctx['units']:
        if u['extraction_role'] not in v7.PRIMARY:continue
        pids=u['paragraph_refs'];nids=sorted(set().union(*(node_by_pid[p] for p in pids)));eids=[e for e in edges if any(set(evidence[ref].get('locator',{}).get('paragraph_refs',[evidence[ref].get('locator',{}).get('paragraph_id')]))&set(pids) for ref in e['edge'].get('evidence_refs',[]))]
        unit_items.append({'id':u['unit_id'],'paragraphs':v8.source_paragraphs(ctx,pids),'linked_nodes':[{'index':i,'type':by[i].get('type'),'name':by[i].get('name'),'property':by[i].get('property'),'value':by[i].get('value'),'unit':by[i].get('unit'),'conditions':by[i].get('conditions'),'description':by[i].get('description'),'ratio_rows':by[i].get('ratio_rows')} for i in nids],'linked_edges':eids})
    first_batches=[(kind,b) for kind,items in [('global',global_items),('coverage',unit_items)] for b in pack(items,args.max_audit_chars)]
    progress.stage('final graph global sweep and source coverage',len(first_batches));reports=[];issues=[];audited=defaultdict(set);entity_index=entities if len(j(entities))<=args.max_audit_chars else []
    def review_batch(job):
        i,kind,batch=job;issues=[];ack=set();ids={x['id'] for x in batch};scope=ids|{x['index'] for x in entity_index}
        for item in batch:
            scope.update(x['index'] for x in item.get('linked_nodes',[]) if x.get('index'));scope.update(x['id'] for x in item.get('linked_edges',[]) if x.get('id'));scope.update(x['id'] for x in item.get('adjacency',[]) if x.get('id'));scope.update(x['index'] for x in item.get('endpoints',[]) if x.get('index'))
        prompt='''You are the final independent scientific QA reviewer of a REAL serialized graph. This is read-only: never output a replacement graph, IDs, offsets or invented scientific facts. For global batches detect inconsistent types, aliases, duplicate/conflicting claims, impossible group-to-individual assignments, missing connections, distinct test conditions and original conflicts. Do not treat source conflicts as errors without evidence. For detail batches compare actual graph fields and endpoints with supplied excerpts, flag unsupported or underdetermined claims and wrong bindings. A visual locator is not image evidence in this call: note inability to independently re-read if relevant, do not claim direct visual verification. For coverage batches compare supplied scientific paragraphs to linked graph facts and edges, flag substantive missing knowledge rather than wording differences. Do not flag every generic background statement. Report only actionable issues. Return {"reviewed_ids":["each inspected item ID"],"findings":[{"ids":["affected supplied item IDs"],"kind":"entity_identity|entity_type|duplicate|wrong_relation|wrong_value|missing_condition|missing_fact|source_conflict|evidence_insufficient|classification|other","severity":"high|medium|low","reason":"specific issue and supporting evidence or why uncertain","suggested_action":"targeted recheck recommendation"}],"limitations":"..."}. No issue is authority to edit. Batch type: '''+kind+'\nGraph hash: '+fingerprint+'\nGlobal entity index (if too large omitted; cross-batch identity coverage limited): '+j(entity_index)+'\nItems: '+j(batch)
        obj,err=(yield ('v9-final-'+kind+':'+str(i+1),prompt,'findings',(),200));entry={'batch':i+1,'kind':kind,'item_ids':sorted(ids),'response':obj,'error':err}
        if obj:
            reviewed=obj.get('reviewed_ids',[])
            if isinstance(reviewed,list):ack.update(x for x in reviewed if isinstance(x,str) and x in ids)
            for f in obj['findings']:
                if not isinstance(f,dict) or not isinstance(f.get('ids'),list) or not f['ids'] or not all(isinstance(x,str) and x in scope for x in f['ids']) or not ids.intersection(f['ids']) or f.get('severity') not in {'high','medium','low'} or not text(f.get('reason')) or f.get('kind') not in {'entity_identity','entity_type','duplicate','wrong_relation','wrong_value','missing_condition','missing_fact','source_conflict','evidence_insufficient','classification','other'}:entry.setdefault('rejected_findings',[]).append(f);continue
                related=set(x for x in f['ids'] if x in by and x not in evidence)
                for x in f['ids']:
                    if x.startswith('edge:') and x[5:].isdigit() and int(x[5:])<len(kg['edges']):
                        e=kg['edges'][int(x[5:])];related.update((e['from_index'],e['to_index']))
                related=sorted(related-set(evidence));facts=sorted({rid for nid in related for rid in by[nid].get('source_fact_ids',[])})
                refs=sorted({pid for nid in related for eid in support.get(nid,[]) for pid in evidence[eid].get('locator',{}).get('paragraph_refs',[])})
                issues.append(v8.issue('final_semantic_'+f['kind'],f['reason'],refs,f['severity'],'needs_targeted_recheck',reviewed_item_ids=f['ids'],related_node_indices=related,related_fact_ids=facts,suggested_action=f.get('suggested_action'),final_audit_batch=i+1))
            if entry.get('rejected_findings'):issues.append(v8.issue('final_sweep_invalid_finding',f'{kind} batch {i+1}: malformed or ungrounded review IDs; see audit.',[],'medium','coverage_limit'))
        missing=ids-ack
        if missing:issues.append(v8.issue('final_sweep_incomplete',f'{kind} batch {i+1}: {len(missing)} item IDs lack explicit review acknowledgement.',[],'high','coverage_limit',reviewed_item_ids=sorted(missing)))
        progress.tick()
        return kind,entry,issues,ack
    def run_batches(batches):
        indexed=[(i,kind,batch) for i,(kind,batch) in enumerate(batches,start=len(reports))]
        for kind,entry,local_issues,ack in ordered_requests(client,indexed,review_batch):
            reports.append(entry);issues.extend(local_issues);audited[kind].update(ack)
    run_batches(first_batches)
    requested=getattr(args,'final_detail','risk')
    risk=set()
    for issue in list(prior_issues)+issues:
        risk.update(x for x in issue.get('related_node_indices',[]) if isinstance(x,str));risk.update(x for x in issue.get('reviewed_item_ids',[]) if isinstance(x,str) and issue.get('issue_type')!='final_sweep_incomplete')
        for q in issue.get('reported_values',[]):
            if isinstance(q,dict) and text(q.get('index')):risk.add(q['index'])
    for n in semantic:
        if n.get('event_class') in {'formulation_statement','figure_observation'} or any(':v9:' in x for x in n.get('source_fact_ids',[])):risk.add(n['index'])
    detail_selected=detail if requested=='all' else [x for x in detail if x['id'] in risk]
    second_batches=list(pack(detail_selected,args.max_audit_chars));progress.stage('final detailed evidence review ('+requested+')',len(second_batches))
    run_batches([('detail',b) for b in second_batches])
    uniq={j([x['issue_type'],sorted(x.get('reviewed_item_ids',[])),x['description']]):x for x in issues}
    return {'graph_sha256':fingerprint,'global_items':len(global_items),'detail_items':len(detail_selected),'detail_mode':requested,'all_detail_items_available':len(detail),'coverage_units':len(unit_items),'acknowledged':{k:len(v) for k,v in audited.items()},'batch_count':len(reports),'global_entity_index_included':bool(entity_index),'complete':not any(r.get('rejected_findings') for r in reports) and len(audited['global'])==len(global_items) and len(audited['detail'])==len(detail_selected) and len(audited['coverage'])==len(unit_items),'batches':reports,'limitations':['Model acknowledgement is not a proof of correctness. Global index may be split; cross-batch comparisons are limited.','Semantic issues are reported only; no graph rewrite or unverified patch. Visual content is separately verified by vision calls.']},list(uniq.values())

# ---------- Replay and orchestration ----------
def load_v81(ctx,path):
    a=plan.read_json(path);require(a.get('extractor_version')==v81.VERSION and a.get('document_id')==ctx['doc'] and a.get('source_md_sha256')==ctx['sha'] and a.get('planner_file_sha256')==ctx['plan_hashes'] and a.get('real_llm_called') is True,'V8.1 audit identity mismatch')
    require(isinstance(a.get('facts'),list) and isinstance(a.get('accepted_replacements'),dict) and isinstance(a.get('admitted_fact_ids'),list),'incomplete V8.1 audit');return a

def replay_binding(ctx,x,allowed):
    # V8.1 stores a normalized stack spelling and its original literal aliases.
    # Revalidate the normalization from those grounded aliases, not the compact spelling.
    x=copy.deepcopy(x)
    if x.get('type')=='group':
        x['locs']=v81.actual_locs(ctx,x.get('locs'),allowed);x['members']=[replay_binding(ctx,m,allowed) for m in x['members']];require(len(x['members'])>=2 and all(m['type'] not in {'group','unresolved'} for m in x['members']),'invalid replay group');return x
    if x.get('scope')=='configuration':
        x['locs']=v81.actual_locs(ctx,x.get('locs'),allowed)
        require(x.get('type')=='device' and text(x.get('name')) and x.get('key')==j(('device_configuration',x['name'])),'invalid configuration identity')
        require(any(v81.stack_name(dict(x,name=alias))==x['name'] for alias in x.get('aliases',[])+[x['name']]),'normalized configuration lacks grounded spelling');return x
    return v81.binding(ctx,x,allowed)

def replay(ctx,prior):
    rs=copy.deepcopy(prior['facts']);allowed=set(v8.all_refs(ctx));accepted={};by={r['id']:r for r in rs};require(len(by)==len(rs),'duplicate original candidate ID')
    old=set(prior['admitted_fact_ids'])
    for r in rs:
        r['prior_admitted']=r['id'] in old;r.pop('graph_index',None)
        if r.get('status')=='supported' and not r.get('problem'):
            try:
                v81.as_observation(r);r['fact'],r['locs']=normalize(ctx,r['fact'],allowed)
                if 'bindings' in r:r['bindings']={fld:replay_binding(ctx,x,allowed) for fld,x in r['bindings'].items()}
            except (ValueError,TypeError,KeyError,AttributeError) as e:r['problem']='baseline revalidation: '+str(e)
    for rid,rr in prior.get('accepted_replacements',{}).items():
        require(rid in by and isinstance(rr,list) and rr,'bad prior replacement lineage');valid=[]
        for r0 in rr:
            r=copy.deepcopy(r0);require(r.get('replaces')==rid,'prior replacement lineage mismatch');r['fact'],r['locs']=normalize(ctx,r['fact'],allowed);r['bindings']={fld:replay_binding(ctx,x,allowed) for fld,x in r['bindings'].items()};require(v81.eligible(r),'prior accepted replacement revalidation failed: '+r['id']);valid.append(r)
        accepted[rid]=valid
    ids=[r['id'] for r in rs]+[r['id'] for rr in accepted.values() for r in rr];require(len(ids)==len(set(ids)) and set(prior['admitted_fact_ids'])<=set(ids),'baseline admission IDs not recoverable')
    return rs,accepted

def performance(client):
    a=client.data['attempts'];ds=sorted(x['duration_s'] for x in a);percent=lambda p:round(ds[min(len(ds)-1,max(0,math.ceil(p*len(ds))-1))],3) if ds else None
    by=defaultdict(list);op=defaultdict(list)
    for x in a:by[x['label'].split(':',1)[0]].append(x)
    for x in client.local:op[x['label']].append(x['seconds'])
    failed=round(sum(x['duration_s'] for x in a if x['status']!='ok'),3);total=round(sum(ds),3)
    report={'session_wall_s':round(time.monotonic()-client.session_start,3),'all_checkpointed_request_attempts':len(a),'successful_attempts':sum(x['status']=='ok' for x in a),'failed_attempts':sum(x['status']!='ok' for x in a),'request_attempt_total_s':total,'failed_attempt_s':failed,'failed_attempt_time_fraction':round(failed/total,4) if total else None,'p50_s':percent(.5),'p90_s':percent(.9),'p95_s':percent(.95),'cache_hits_this_session':client.cache_hits,'token_totals_returned':{k:sum(x[k] for x in a if type(x.get(k)) in (int,float)) for k in ('prompt_tokens','completion_tokens','reasoning_tokens')},'error_counts':dict(Counter(x.get('error','unspecified') for x in a if x['status']!='ok')),'by_task_type':{k:{'attempts':len(v),'failed':sum(x['status']!='ok' for x in v),'duration_s':round(sum(x['duration_s'] for x in v),3),'http_s':round(sum(x.get('timing',{}).get('http_request_s',0) for x in v),3)} for k,v in by.items()},'local_operation_totals_this_session':{k:{'count':len(v),'seconds':round(sum(v),4)} for k,v in op.items()},'top_slowest':[{'label':x['label'],'seconds':x['duration_s'],'status':x['status'],'error':x.get('error'),'tokens':x.get('completion_tokens')} for x in sorted(a,key=lambda q:q['duration_s'],reverse=True)[:10]],'local_operation_timings_this_session':client.local,'limitations':'HTTP time includes server queue, inference and network. Non-streaming API cannot separate them. Session wall time excludes prior interrupted sessions; checkpointed attempts include prior sessions. Final publication time is not included. Last checkpoint-write measurement may be unavailable on a resumed interrupted run; legacy pipeline local operations are less finely instrumented.'}

    report['session_id']=client.session_id
    report['concurrency']=client.limiter.snapshot()
    report['stage_wall_times_this_session']=client.progress.snapshot()
    report['local_and_request_totals_note']='Operation and request duration sums may overlap and are not wall-clock times. Only HTTP attempts are concurrent; scientific reduction is on the main thread.'
    report['limitations']+=' Final checkpoint-write duration is recorded after its own write, so the last saved attempt may omit that duration if interrupted.'
    return report

@contextmanager
def vocab_lock(path):
    path.parent.mkdir(parents=True,exist_ok=True);lock=path.with_suffix(path.suffix+'.lock')
    try:fd=os.open(str(lock),os.O_CREAT|os.O_EXCL|os.O_WRONLY)
    except FileExistsError:raise ValueError('Commit/run lock exists; check for active run before removing: '+str(lock))
    try:
        os.write(fd,str(os.getpid()).encode());os.close(fd);yield
    finally:lock.unlink(missing_ok=True)

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--paper');p.add_argument('--workers',type=int,choices=(1,2,3),default=3,help='Maximum parallel independent LLM requests; 1 restores serial scheduling');p.add_argument('--root',default='.');p.add_argument('--execute',action='store_true');p.add_argument('--self-test',action='store_true');p.add_argument('--concurrency-self-test',action='store_true');p.add_argument('--fresh',action='store_true');p.add_argument('--reuse-audit');p.add_argument('--pdf');p.add_argument('--no-vision',action='store_true');p.add_argument('--ask-key',action='store_true');p.add_argument('--max-tokens',type=int,default=8192);p.add_argument('--max-token-ceiling',type=int,default=16384);p.add_argument('--timeout',type=int,default=300);p.add_argument('--batch-size',type=int,default=8);p.add_argument('--entity-batch',type=int,default=12);p.add_argument('--repair-batch',type=int,default=4);p.add_argument('--visual-batch',type=int,default=4);p.add_argument('--vocab-batch',type=int,default=12);p.add_argument('--max-audit-chars',type=int,default=28000);p.add_argument('--final-detail',choices=('risk','all'),default='risk');p.add_argument('--no-final-sweep',action='store_true',help='Diagnostic only; reports incomplete final review');p.add_argument('--no-vocab',action='store_true',help='Diagnostic only; no classification updates');args=p.parse_args()
    if args.concurrency_self_test:require(not args.execute,'self-test cannot execute');concurrency_self_test();return
    if args.self_test:require(not args.execute,'self-test cannot execute');self_test();return
    require(args.paper and args.paper.isdigit() and 1<=len(args.paper)<=3,'--paper must be 1-3 digits');require(1024<=args.max_tokens<=args.max_token_ceiling<=32768 and min(args.timeout,args.batch_size,args.entity_batch,args.repair_batch,args.visual_batch,args.vocab_batch)>0 and 8000<=args.max_audit_chars<=60000,'bad options');require(not(args.fresh and args.reuse_audit),'fresh/reuse conflict')
    root=Path(args.root).resolve();ctx=v7.load_context(root,args.paper.zfill(3));dst=root/'outputs'/'normalized_v91'/ctx['doc'];require(not dst.exists(),'V9.1 result already exists: '+str(dst));ap=Path(args.reuse_audit).resolve() if args.reuse_audit else root/'outputs'/'normalized_v81'/ctx['doc']/'extraction_audit.json';v8path=root/'outputs'/'normalized_v8'/ctx['doc']/'extraction_audit.json'
    prior=None;used=None
    if not args.fresh and ap.is_file():prior=load_v81(ctx,ap);used=ap
    elif args.reuse_audit:raise ValueError('explicit V8.1 audit missing')
    elif not args.fresh and v8path.is_file():prior=v81.load_prior(ctx,v8path);used=v8path
    lib=v8.EvidenceLibrary(ctx,args.pdf,enabled=not args.no_vision);rs,accepted=replay(ctx,prior) if prior else (None,{})
    vp=root/'config'/'controlled_vocabularies.json';voc=load_vocab(vp);voc_hash=sha(vp) if vp.is_file() else None
    print('PAPER:',ctx['doc'],'\nMODE:',('incremental '+prior['extractor_version'] if prior else 'fresh / V7 reuse via tested text pipeline'),'\nOUTPUT:',dst)
    if prior:print('BASELINE:',len(rs),'original records;',len(prior['admitted_fact_ids']),'previously admitted; accepted replacement groups:',len(accepted),'\nTARGETED REPAIR:',sum(r['id'] not in accepted for r in v81.repair_targets(rs,v81.condition_findings(prior))))
    print('VISUAL TASKS:',len(v81.visual_tasks(ctx,lib)),'PDF:',lib.pdf or lib.reason,'\nFINAL SWEEP:',not args.no_final_sweep,'VOCABULARY:',not args.no_vocab)
    print('MAX WORKERS:',args.workers,'| parallel: repair, figure, final review; legacy initial extraction and vocabulary: serial')
    if not args.execute:print('DRY RUN: no LLM calls or project writes');return
    url,model,key=plan.connection_details();require(parse.urlsplit(url).scheme in {'http','https'} and parse.urlsplit(url).hostname and not parse.urlsplit(url).username and not parse.urlsplit(url).query,'invalid endpoint URL')
    if args.ask_key:key=getpass.getpass('API key (hidden): ')
    if prior:require(prior.get('model')==model,'baseline model differs from configured model')
    sig=v8.source_signature(ctx,lib,used if used else (ctx['base']/'extraction_audit.json' if not args.fresh and (ctx['base']/'extraction_audit.json').is_file() else None),args);sig.update(v9_version=VERSION,v9_script_sha=sha(__file__),v81_script_sha=sha(v81.__file__),model=model,endpoint=url,vocab_sha=voc_hash,extra_options={k:getattr(args,k) for k in ('repair_batch','visual_batch','vocab_batch','max_audit_chars','final_detail','no_final_sweep','no_vocab')})
    cp=ctx['base']/'.extract_v91_checkpoint.json'
    with vocab_lock(cp), Progress() as progress:
        client=Client(cp,sig,args,(url,model,key),progress=progress)
        if prior is None:
            progress.stage('initial text extraction / omission / review (legacy pipeline; dynamic)')
            with client.timed('fresh_baseline'):prior=v81.fresh_baseline(ctx,lib,client,args);rs,accepted=replay(ctx,prior)
        accepted,repair_log=repair(client,ctx,lib,rs,prior,accepted,args,progress)
        repair_log={**copy.deepcopy(prior.get('repair_log',{})),**repair_log}
        visual,vlog=visual_extract(client,ctx,lib,args,progress) if not args.no_vision else ([],[])
        progress.stage('deterministic graph build',1)
        with client.timed('graph_build_and_validation'):kg,review,audit=v81.build_outputs(ctx,lib,client,args,prior,rs,accepted,repair_log,visual,vlog);kg['extractor_version']=VERSION;validate_graph(kg,ctx)
        progress.tick()
        if args.no_vocab:vnew,vlog2=voc,{'unresolved':[],'classified_field_count':0,'total_fields':None,'skipped':True}
        else:vnew,vlog2=classify(client,kg,voc,args,progress)
        audit['controlled_vocabulary']=vlog2;audit['controlled_vocabulary_snapshot']=vnew;review['verification_summary']['controlled_vocabulary']= {k:vlog2.get(k) for k in ('classified_field_count','total_fields','snapshot_sha256','skipped')}
        if vlog2['unresolved'] or args.no_vocab:review['issues'].append(v8.issue('classification_incomplete',str(len(vlog2['unresolved']))+' unresolved category terms; see audit (or classification skipped).',[],'medium','coverage_limit'))
        # Serialize before final review; only reviewed bytes are published, never patched by model.
        kg=json.loads(j(kg));validate_graph(kg,ctx)
        if args.no_final_sweep:fa={'complete':False,'skipped':True,'graph_sha256':digest(kg)};extra=[v8.issue('final_sweep_skipped','Final semantic audit explicitly skipped.',[],'high','coverage_limit')]
        else:fa,extra=final_sweep(client,kg,ctx,args,progress,review['issues'])
        require(fa['graph_sha256']==digest(kg),'graph changed after final sweep');review['issues'].extend(extra);review['issues']=v7.assign_issue_ids(review['issues'],ctx['paper']);review['verification_summary']['final_semantic_sweep']={k:v for k,v in fa.items() if k not in {'batches','limitations'}};review['verification_summary']['production_import_ready']=False;review['overall_status']='v91_parallel_candidate_final_review_reported_not_production_accepted'
        audit.update(extractor_version=VERSION,final_graph_audit=fa,model_calls=client.data['calls'],attempts=client.data['attempts'],performance=performance(client),verification_summary=review['verification_summary']);audit['limitations']+=['V9 final graph review is read-only, flags issues for a later source-grounded repair; it does not auto-edit graph.','New-paper initial extraction still uses the serial V8.1 legacy pipeline; V9.1 parallelizes independent repair, figure and final audit requests only.','Dynamic vocabulary is a candidate semantic registry, not an authoritative ontology.']
        require(sha(ctx['md_file'])==ctx['sha'],'MD changed during run')
        if lib.pdf:require(sha(lib.pdf)==lib.file_hash,'PDF changed during run')
        if used:require(sha(used)==sig['audit_sha'],'baseline changed during run')
        require(not dst.exists(),'output appeared during execution')
        progress.stage('publish candidate',1)
        if not args.no_vocab:
            with vocab_lock(vp):
                require((sha(vp) if vp.is_file() else None)==voc_hash,'shared vocabulary changed during execution; not overwriting. Preserve checkpoint and reconcile.')
                # Graph carries vocabulary snapshot. Commit it only after successful candidate publication.
                v8.publish(dst,kg,review,audit)
                try:v8.atomic(vp,vnew)
                except OSError as e:print('WARNING: candidate published, shared vocabulary write failed; use snapshot in audit; checkpoint retained:',type(e).__name__,flush=True);raise
        else:v8.publish(dst,kg,review,audit)
        cp.unlink(missing_ok=True);progress.tick();print('V9.1 CANDIDATE COMPLETE:',len(kg['nodes'])+1,'nodes;',len(kg['edges']),'edges;',len(review['issues']),'issues');print('OUTPUT:',dst);print('FINAL SWEEP COMPLETE:',fa['complete']);print('CONCURRENCY:',j(client.limiter.snapshot()));print('PRODUCTION IMPORT READY: False (multi-paper acceptance required)')

def concurrency_self_test():
    """No network, no project files. Exercise the actual dependency scheduler."""
    class FakeClient:
        def __init__(self,workers):
            self.limiter=AdaptiveLimiter(workers);self.lock=threading.Lock();self.calls=[]
        def ask(self,label,prompt,check,images=()):
            with self.limiter.slot():
                # Reverse response order to exercise deterministic reduction.
                time.sleep(.025 if label.endswith('0') else .006)
                obj={'decisions':[{'id':label}]};check(obj)
                with self.lock:self.calls.append(label)
                return obj
    def job(i):
        assert threading.get_ident()==main_thread
        o,e=yield ('extract-'+str(i),'synthetic','decisions',(),8)
        assert not e and o['decisions'][0]['id']=='extract-'+str(i)
        assert threading.get_ident()==main_thread
        o,e=yield ('verify-'+str(i),'synthetic','decisions',(),8)
        assert not e and o['decisions'][0]['id']=='verify-'+str(i)
        return i
    main_thread=threading.get_ident()
    one=FakeClient(1);three=FakeClient(3)
    assert ordered_requests(one,range(6),job)==list(range(6))
    assert ordered_requests(three,range(6),job)==list(range(6))
    assert one.limiter.snapshot()['peak_http_in_flight_this_session']==1
    assert three.limiter.snapshot()['peak_http_in_flight_this_session']==3
    assert sorted(one.calls)==sorted(three.calls)
    for i in range(6):assert three.calls.index('extract-'+str(i))<three.calls.index('verify-'+str(i))
    # A generator can complete without issuing any model request (cached/prior
    # evidence path), and empty stages are valid.
    def immediate(i):
        if False:yield None
        return i
    assert ordered_requests(three,[],job)==[]
    assert ordered_requests(three,range(4),immediate)==list(range(4))
    reduced=FakeClient(3);reduced.limiter.pressure('HTTP_429');reduced.limiter.pressure('timeout')
    assert ordered_requests(reduced,range(3),job)==list(range(3))
    assert reduced.limiter.snapshot()['peak_http_in_flight_this_session']==1
    assert [e['to'] for e in reduced.limiter.snapshot()['degradation_events']]==[2,1]
    reduced.limiter.pressure('HTTP_503')
    assert len(reduced.limiter.snapshot()['degradation_events'])==2
    print('CONCURRENCY SELF-TEST PASS: serial/3-way scheduling, dependency order, main-thread validation, stable output, empty tasks, adaptive reduction; NO NETWORK')


def self_test():
    concurrency_self_test()
    s='A and B were mixed at 8:1 and 4:2, named S1 and S2, respectively. The film was flexible.';pid='p1';ctx={'paper':'001','original':s,'rows':{pid:{'paragraph_id':pid,'start_char':0,'end_char':len(s),'text':s,'section':'Methods'}}};allowed={pid};ev=[{'paragraph_id':pid,'quote':'A and B were mixed at 8:1 and 4:2, named S1 and S2, respectively.'}]
    q={'kind':'recipe','name':'formulations','components':['A','B'],'rows':[{'label':'S1','ratios':[8,1]},{'label':'S2','ratios':[4,2]}],'evidence':ev};f,ll,ch=normalize_repair(ctx,q,allowed)
    r={'id':'x','unit_id':'u','fact':{'kind':'composition','amount':{'value':'8:1, 4:2'},'evidence':ev}};p={'status':'supported','replacements':[{'fact':q,'origin':'paper_report','entities':{'components:0':{'entity_type':'material','canonical':'A','scope':'local','reason':'literal','evidence':ev},'components:1':{'entity_type':'material','canonical':'B','scope':'local','reason':'literal','evidence':ev},'row:0':{'entity_type':'series','canonical':'S1','scope':'local','reason':'label','evidence':ev}}}]};rr,errs=replacement_group(ctx,r,p,allowed,{},False);assert len(rr)==1 and not errs,errs;assert replacement_group(ctx,r,None,allowed,{})[1]
    bad=copy.deepcopy(p);bad['replacements'][0]['fact']['rows'][0]['ratios']=[8,2];assert replacement_group(ctx,r,bad,allowed,{})[1]
    l,expanded=grounded_evidence(ctx,{'paragraph_id':pid,'quote':'different quote'},allowed);assert expanded and l['quote']==s
    good={'panel':'a','page':2,'bbox':[.1,.1,.9,.9],'subject':'S1','property':'morphology','description':'porous','reading_mode':'qualitative','value':None,'unit':None};assert normalize_visual(good,{'pages':[2]})['unit']=='';bad=dict(good,reading_mode='exact_label');
    try:normalize_visual(bad,{'pages':[2]});raise AssertionError('missing quantitative value accepted')
    except ValueError:pass
    assert rows_by_id({'decisions':[{'id':'a'},{'id':'b'},{'id':'b'},None]},'decisions',{'a','b'})=={'a':{'id':'a'}}
    assert len(list(pack([{'id':str(i),'s':'a'*10} for i in range(10)],60)))>1
    assert term_lookup([{'id':'1','name':'Conductivity','aliases':['ionic conductivity']}],'ionic conductivity')[0]['id']=='1'
    print('SELF-TEST PASS: recipe role adaptation, ratios, source expansion, null visual units, item-level verdicts, vocab aliases, batching; NO NETWORK')

if __name__=='__main__':
    try:main()
    except KeyboardInterrupt:print('\nINTERRUPTED; V9.1 checkpoint retained if created.',file=sys.stderr);sys.exit(130)
    except Exception as e:print('ERROR:',str(e),file=sys.stderr);sys.exit(1)
