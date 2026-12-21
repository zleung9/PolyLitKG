#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""PolyLitKG independent streaming capability probe (stdlib only).
Default: dry run. --execute sends ONE synthetic, non-sensitive request.
No graph changes, no automatic retries, no reasoning text or API key stored.
"""
import argparse
import getpass
import io
import json
import os
import re
import shutil
import statistics
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib import error, parse, request

EXPECTED = {
    "A_mass_parts": 1, "B_mass_parts": 2,
    "drying_temperature_C": 80, "drying_time_h": 12,
    "S1_conductivity_S_cm": 0.0001, "S2_conductivity_S_cm": 0.0002,
    "measurement_temperature_C": 50,
    "S2_transference_number": 0.478
}
PROMPT = """Synthetic scientific extraction test, not an actual paper.
A and B were mixed in a mass ratio A:B = 1:2. The film was dried at
80 degrees Celsius for 12 hours. At 50 degrees Celsius, S1 and S2 had
ionic conductivities of 1e-4 and 2e-4 S/cm, respectively.
The lithium-ion transference number of S2 was 0.478.
Extract only explicitly stated values; do not infer absolute masses.
Return exactly one JSON object, no Markdown or explanation, with these
eight keys, all numeric values:
A_mass_parts, B_mass_parts, drying_temperature_C, drying_time_h,
S1_conductivity_S_cm, S2_conductivity_S_cm,
measurement_temperature_C, S2_transference_number."""
MAX_BYTES = 4 * 1024 * 1024
SPREAD_THRESHOLD_S = 0.5

class NoRedirect(request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None

def check_url(url):
    p = parse.urlsplit(url)
    if (p.scheme not in ("http", "https") or not p.hostname or p.username
        or p.password or p.query or p.fragment
        or not p.path.rstrip("/").endswith("/chat/completions")):
        raise ValueError("Set POLYLITKG_LLM_URL to the full chat/completions endpoint.")
    return url

def redact(text, key):
    text = str(text)
    return text.replace(key, "[REDACTED]") if key else text

class Display:
    def __init__(self, enabled=True):
        self.enabled = enabled
        self.tty = sys.stdout.isatty()
        self.last = 0.0
        self.stage = None
        self.drawn = False

    def __call__(self, stage, elapsed, reasoning_chars, answer_chars, count):
        if not self.enabled:
            return
        now = time.monotonic()
        interval = 1.0 if self.tty else 8.0
        if stage == self.stage and now-self.last < interval:
            return
        self.stage, self.last = stage, now
        line = (f"{stage} | {elapsed:.1f}s | chunks={count} | "
                f"reasoning chars={reasoning_chars} | answer chars={answer_chars}")
        if self.tty:
            width = max(30, shutil.get_terminal_size((120, 24)).columns-1)
            print("\r"+line[:width].ljust(width), end="", flush=True)
            self.drawn = True
        else:
            print(line, flush=True)

    def close(self):
        if self.drawn:
            print(flush=True)
            self.drawn = False

class Probe:
    def __init__(self, clock=time.monotonic, display=None):
        self.clock = clock
        self.start = clock()
        self.display = display or Display(False)
        self.transport = "unknown"
        self.http_status = None
        self.content_type = ""
        self.header_s = None
        self.first_event_s = None
        self.events = []
        self.reasoning_chars = self.answer_chars = 0
        self.answer = []
        self.reasoning_fields = set()
        self.finish_reason = None
        self.usage = None
        self.done_marker = False
        self.eof = False
        self.error = None

    def elapsed(self):
        return self.clock()-self.start

    def ingest(self, obj, streaming):
        if not isinstance(obj, dict):
            raise ValueError("Response event is not a JSON object.")
        if obj.get("error"):
            # Do not persist arbitrary server error payloads or secrets.
            raise ValueError("Server returned an error event.")
        if isinstance(obj.get("usage"), dict):
            self.usage = obj["usage"]
        if self.first_event_s is None:
            self.first_event_s = self.elapsed()
        choices = obj.get("choices")
        if not isinstance(choices, list):
            raise ValueError("Missing choices array.")
        for ch in choices:
            if not isinstance(ch, dict) or ch.get("index", 0) != 0:
                continue
            finish = ch.get("finish_reason")
            if isinstance(finish, str):
                self.finish_reason = finish
            data = ch.get("delta" if streaming else "message") or {}
            if not isinstance(data, dict):
                raise ValueError("Invalid delta/message.")
            r = ""
            # Some compatible gateways publish the same fragment under both names.
            # Count it once; never save the actual reasoning text.
            for field in ("reasoning_content", "reasoning"):
                v = data.get(field)
                if isinstance(v, str) and v:
                    self.reasoning_fields.add(field)
                    if not r:
                        r = v
            c = data.get("content")
            if c is None:
                c = ""
            if not isinstance(c, str):
                raise ValueError("Non-text content in a text-only test.")
            if r or c:
                self.reasoning_chars += len(r)
                self.answer_chars += len(c)
                self.answer.append(c)
                self.events.append({
                    "arrival_s": round(self.elapsed(), 6),
                    "reasoning_chars": len(r), "answer_chars": len(c)
                })
                self.display("ANSWER" if self.answer_chars else "REASONING",
                             self.elapsed(), self.reasoning_chars,
                             self.answer_chars, len(self.events))

    def receive(self, response):
        self.http_status = getattr(response, "status", 200)
        self.content_type = response.headers.get("Content-Type", "")
        self.header_s = self.elapsed()
        self.display("HEADERS", self.elapsed(), 0, 0, 0)
        consumed = 0

        def line():
            nonlocal consumed
            b = response.readline(MAX_BYTES-consumed+1)
            consumed += len(b)
            if consumed > MAX_BYTES:
                raise ValueError("Response size exceeded safety cap.")
            return b

        first = line()
        # Handle blank leading lines and UTF-8 BOM. Inspect body, not just header.
        while first and not first.strip():
            first = line()
        if not first:
            self.eof = True
            raise ValueError("Empty response body.")
        prefix = first.decode("utf-8-sig").lstrip()
        is_sse = ("text/event-stream" in self.content_type.lower()
                  or prefix.startswith(("data:", "event:", "id:", "retry:", ":")))
        # Some gateways advertise SSE but return a full JSON object.
        if prefix.startswith("{"):
            is_sse = False
        if not is_sse:
            self.transport = "json_response"
            rest = response.read(MAX_BYTES-consumed+1)
            if consumed+len(rest) > MAX_BYTES:
                raise ValueError("Response size exceeded safety cap.")
            self.ingest(json.loads((first+rest).decode("utf-8-sig")), False)
            self.eof = True
            return

        self.transport = "sse"
        data_lines = []

        def dispatch():
            if not data_lines:
                return False
            payload = "\n".join(data_lines)
            data_lines.clear()
            if payload.strip() == "[DONE]":
                self.done_marker = True
                return True
            self.ingest(json.loads(payload), True)
            return False

        current = first
        first_line = True
        while current:
            s = current.decode("utf-8-sig" if first_line else "utf-8").rstrip("\r\n")
            first_line = False
            if not s:
                if dispatch():
                    return
            elif s.startswith("data:"):
                value = s[5:]
                data_lines.append(value[1:] if value.startswith(" ") else value)
            # SSE comments/heartbeats and metadata do not count as model tokens.
            current = line()
        self.eof = True
        # Be tolerant of a final event lacking a trailing blank line,
        # but mark absence of the protocol terminator in the report.
        dispatch()

    def report(self, key=""):
        events = self.events
        times = [e["arrival_s"] for e in events]
        gaps = [b-a for a,b in zip(times, times[1:])]
        spread = (times[-1]-times[0]) if len(times)>1 else 0.0
        if self.transport == "sse" and len(events)>1 and spread >= SPREAD_THRESHOLD_S:
            verdict = "STREAM_OBSERVED"
        elif self.transport == "sse" and events:
            verdict = "SSE_TIMING_INCONCLUSIVE"
        elif self.transport == "sse":
            verdict = "SSE_NO_MODEL_CONTENT"
        elif self.transport == "json_response":
            verdict = "NON_STREAM_JSON"
        else:
            verdict = "NO_RESPONSE_FORMAT_CONFIRMED"

        rt = [e["arrival_s"] for e in events if e["reasoning_chars"]]
        at = [e["arrival_s"] for e in events if e["answer_chars"]]
        final = "".join(self.answer)
        score = {"correct": 0, "total": len(EXPECTED), "pass": False}
        try:
            obj = json.loads(final)
            if isinstance(obj, dict):
                matches = [k for k, v in EXPECTED.items()
                           if type(obj.get(k)) in (int, float) and obj[k] == v]
                score = {"correct": len(matches), "total": len(EXPECTED),
                         "pass": len(matches)==len(EXPECTED) and set(obj)==set(EXPECTED),
                         "wrong_or_missing": [k for k in EXPECTED if k not in matches],
                         "extra_fields_count": len(set(obj)-set(EXPECTED))}
        except (ValueError, TypeError):
            pass

        usage = self.usage or {}
        details = usage.get("completion_tokens_details") or {}
        if not isinstance(details, dict):
            details = {}
        usage_out = {}
        for name, value in {
            "prompt_tokens": usage.get("prompt_tokens"),
            "completion_tokens": usage.get("completion_tokens"),
            "total_tokens": usage.get("total_tokens"),
            "reasoning_tokens": details.get("reasoning_tokens", usage.get("reasoning_tokens"))
        }.items():
            if type(value) in (int, float):
                usage_out[name] = value

        # A syntactically complete answer alone does not prove a clean termination.
        complete = self.error is None and self.finish_reason == "stop" and score["pass"]
        return {
            "transport": self.transport, "stream_verdict": verdict,
            "http_status": self.http_status, "content_type": self.content_type,
            "http_headers_s": self.header_s, "first_event_s": self.first_event_s,
            "first_model_content_s": times[0] if times else None,
            "first_reasoning_s": rt[0] if rt else None,
            "last_reasoning_s": rt[-1] if rt else None,
            "first_answer_s": at[0] if at else None,
            "last_answer_s": at[-1] if at else None,
            "reasoning_chunks": len(rt), "answer_chunks": len(at),
            "substantive_chunks": len(events),
            "content_arrival_spread_s": round(spread, 6),
            "median_content_gap_s": statistics.median(gaps) if gaps else None,
            "max_content_gap_s": max(gaps) if gaps else None,
            "reasoning_fields": sorted(self.reasoning_fields),
            "reasoning_chars": self.reasoning_chars, "answer_chars": self.answer_chars,
            "finish_reason": self.finish_reason, "done_marker": self.done_marker,
            "connection_eof": self.eof, "elapsed_s": round(self.elapsed(), 6),
            "usage": usage_out, "score": score, "complete_correct_answer": complete,
            "error": self.error, "final_content": redact(final, key)[:20000],
            "events": events,
            "limitations": [
                "Chunk arrival times measure the client, not server GPU execution.",
                "SSE with multiple content events spread by >=0.5s is observed incremental delivery; shorter bursts are inconclusive.",
                "Characters are not tokens. Missing usage/reasoning fields do not prove no reasoning.",
                "Socket timeout is a blocking I/O timeout, not a hard total deadline.",
                "Only final answer text is retained; reasoning text is not retained."
            ]
        }

def self_test():
    # Mock response and clock: no network, no credentials.
    class Mock(io.BytesIO):
        def __init__(self, data, ct, clock):
            super().__init__(data)
            self.headers = {"Content-Type": ct}
            self.clock = clock
        def readline(self, *args):
            self.clock[0] += 0.3
            return super().readline(*args)
    def frame(delta=None, finish=None):
        return "data: "+json.dumps({"choices":[{"index":0,"delta":delta or {},
                                                "finish_reason":finish}]})+"\n\n"
    answer = json.dumps(EXPECTED)
    stream = (": heartbeat\n\n"+frame({"reasoning_content":"mock A"})
              +frame({"reasoning":"mock B"})+frame({"content":answer[:45]})
              +frame({"content":answer[45:]})+frame(finish="stop")
              +"data: "+json.dumps({"choices":[],"usage":{"completion_tokens":20,
                   "completion_tokens_details":{"reasoning_tokens":10}}})+"\n\n"
              +"data: [DONE]\n\n")
    clock = [0.0]
    p = Probe(clock=lambda:clock[0])
    p.receive(Mock(stream.encode(), "text/event-stream", clock))
    r = p.report()
    assert r["stream_verdict"]=="STREAM_OBSERVED"
    assert r["complete_correct_answer"] and r["done_marker"]
    assert r["reasoning_chunks"]==2 and r["answer_chunks"]==2
    assert r["usage"]["reasoning_tokens"]==10 and "mock A" not in json.dumps(r)
    # Full JSON fallback, despite stream=True.
    clock = [0.0]
    p = Probe(clock=lambda:clock[0])
    fallback = {"choices":[{"message":{"content":answer,"reasoning_content":"hidden"},
                            "finish_reason":"stop"}]}
    p.receive(Mock(json.dumps(fallback).encode(), "application/json", clock))
    r = p.report()
    assert r["stream_verdict"]=="NON_STREAM_JSON" and r["complete_correct_answer"]
    # A truncated stream may still prove streaming capability, but cannot pass completion.
    clock = [0.0]
    p = Probe(clock=lambda:clock[0])
    p.receive(Mock((frame({"content":"{"})+frame({"content":'"x":'})
                    +frame(finish="length")+"data: [DONE]\n\n").encode(),
                   "text/event-stream", clock))
    r = p.report()
    assert r["stream_verdict"]=="STREAM_OBSERVED" and not r["complete_correct_answer"]
    # Buffered SSE is not proof of live delivery.
    p = Probe(clock=lambda:0.0)
    p.receive(Mock(stream.encode(), "text/event-stream", [0.0]))
    assert p.report()["stream_verdict"]=="SSE_TIMING_INCONCLUSIVE"
    print("SELF-TEST PASS: SSE, reasoning fields, usage, JSON fallback, truncation, buffered SSE; NO NETWORK")

def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--execute", action="store_true")
    ap.add_argument("--self-test", action="store_true")
    ap.add_argument("--include-usage", action="store_true",
                    help="Optional extra API parameter; use after basic streaming test.")
    ap.add_argument("--ask-key", action="store_true")
    ap.add_argument("--max-tokens", type=int, default=8192)
    ap.add_argument("--timeout", type=int, default=180)
    ap.add_argument("--out-dir", type=Path, default=Path("outputs/llm_benchmarks"))
    a = ap.parse_args()
    if a.self_test:
        if a.execute:
            ap.error("self-test cannot execute")
        self_test()
        return 0
    if not 512<=a.max_tokens<=32768 or not 10<=a.timeout<=600:
        ap.error("max-tokens: 512..32768; timeout: 10..600")
    print("PolyLitKG STREAMING PROBE | 1 synthetic request | no graph changes")
    print("MODEL:", os.environ.get("POLYLITKG_LLM_MODEL", "(not configured)"))
    print("stream=True | include_usage:", a.include_usage,
          "| max_tokens:", a.max_tokens, "| socket timeout:", a.timeout)
    if not a.execute:
        print("DRY RUN: no request or file writes. Use --execute.")
        return 0
    url = check_url(os.environ.get("POLYLITKG_LLM_URL", "").strip())
    model = os.environ.get("POLYLITKG_LLM_MODEL", "").strip()
    if not model:
        ap.error("Set POLYLITKG_LLM_MODEL.")
    key = (getpass.getpass("API key (hidden): ") if a.ask_key
           else os.environ.get("POLYLITKG_LLM_API_KEY", ""))
    payload = {"model": model, "messages":[
        {"role":"system","content":"Extract explicit facts and return a valid JSON object."},
        {"role":"user","content":"Test tag "+uuid.uuid4().hex+" (ignore tag).\n"+PROMPT}
    ], "temperature":0.1, "max_tokens":a.max_tokens, "stream":True}
    if a.include_usage:
        payload["stream_options"]={"include_usage":True}
    headers={"Content-Type":"application/json", "Accept":"text/event-stream"}
    if key:
        headers["Authorization"]="Bearer "+key
    req=request.Request(url, data=json.dumps(payload).encode("utf-8"),
                        headers=headers, method="POST")
    opener=request.build_opener(NoRedirect())
    display=Display()
    p=Probe(display=display)
    print("REQUEST SENT: waiting for response headers / content...", flush=True)
    try:
        with opener.open(req, timeout=a.timeout) as response:
            p.receive(response)
    except error.HTTPError as e:
        p.http_status=e.code
        p.error=f"HTTP_{e.code}"
    except KeyboardInterrupt:
        p.error="interrupted_by_user"
    except (error.URLError, OSError, TimeoutError, ValueError, TypeError,
            KeyError, AttributeError) as e:
        if isinstance(e, TimeoutError) or isinstance(getattr(e,"reason",None),TimeoutError):
            p.error="socket_timeout"
        else:
            p.error=redact(str(e),key)[:300]
    finally:
        display.close()
    r=p.report(key)
    r.update(model=model, requested_stream=True, requested_include_usage=a.include_usage,
             max_tokens=a.max_tokens, socket_timeout_s=a.timeout,
             created_utc=datetime.now(timezone.utc).isoformat())
    a.out_dir.mkdir(parents=True, exist_ok=True)
    outfile=a.out_dir/("llm_streaming_"+datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
                       +"_"+uuid.uuid4().hex[:8]+".json")
    outfile.write_text(json.dumps(r,ensure_ascii=False,indent=2),encoding="utf-8")
    print("\nSTREAM VERDICT:",r["stream_verdict"])
    print("TRANSPORT:",r["transport"],"| HTTP:",r["http_status"],
          "| FINISH:",r["finish_reason"],"| DONE:",r["done_marker"])
    print("FIRST MODEL CONTENT:",r["first_model_content_s"],"s",
          "| FIRST REASONING:",r["first_reasoning_s"],"s",
          "| FIRST ANSWER:",r["first_answer_s"],"s")
    print("REASONING CHUNKS:",r["reasoning_chunks"],"| ANSWER CHUNKS:",r["answer_chunks"],
          "| ARRIVAL SPREAD:",r["content_arrival_spread_s"],"s")
    print("USAGE:",json.dumps(r["usage"]),"| ELAPSED:",r["elapsed_s"],"s")
    print("JSON SCORE:",r["score"]["correct"],"/",r["score"]["total"],
          "| COMPLETE CORRECT ANSWER:",r["complete_correct_answer"])
    if r["error"]:
        print("ERROR:",r["error"])
    print("REPORT:",outfile)
    print("STREAMING TEST COMPLETE (see verdict and score; not necessarily a pass)")
    return 0 if r["complete_correct_answer"] else 2

if __name__=="__main__":
    try:
        sys.exit(main())
    except ValueError as e:
        print("ERROR:",str(e),file=sys.stderr)
        sys.exit(2)
