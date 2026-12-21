#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""批量扫描已处理的 Markdown，生成本地 CSV + 可搜索的 HTML 摘要目录。
仅使用 Python 标准库；不联网、不调用模型、不读写 Neo4j。

运行例子：
 python src/build_literature_index.py --root "input/candidates"
"""

import argparse
import csv
import html
import re
from pathlib import Path

HEADING = re.compile(r"^\s*#{1,6}\s+(.+?)\s*$")
IMG = re.compile(r"!\[[^\]]*\]\([^)]+\)")
HTML_TAG = re.compile(r"<[^>]+>")

POLYMER = {
    "PVDF-HFP": r"\bPVDF[\-\s–]?HFP\b|vinylidene fluoride.{0,35}hexafluoropropylene",
    "PEO": r"\bPEO\b|poly[\-\s]?\(?(?:ethylene oxide)\)?",
    "PAN": r"\bPAN\b|polyacrylonitrile",
    "PVDF": r"\bPVDF\b|poly[\-\s]?\(vinylidene fluoride\)",
    "PMMA": r"\bPMMA\b|polymethyl methacrylate",
    "P(VDF-TrFE)": r"VDF[\-\s]?TrFE",
}
FILLER = {
    "LAWTP": r"\bLAWTP\b", "LATP": r"\bLATP\b", "LLZTO": r"\bLLZTO\b",
    "LLZO": r"\bLLZO\b", "LAGP": r"\bLAGP\b", "LLTO": r"\bLLTO\b",
    "NASICON": r"\bNASICON\b",
    "Al2O3": r"\bAl2O3\b|alumina", "TiO2": r"\bTiO2\b|titanium dioxide",
    "SiO2": r"\bSiO2\b|silica", "MOF": r"\bMOFs?\b|metal.organic framework",
    "MXene": r"\bMXene\b",
}
PROPERTY = {
    "ionic conductivity": r"ionic conductivit",
    "Li+ transference": r"transference number",
    "stability window": r"stability window|electrochemical window",
    "cycling": r"cycl(?:e|ing|ability|es)",
    "capacity": r"(?<!heat )capacity|capacities",
}


def clean(text):
    text = IMG.sub(" ", text)
    text = HTML_TAG.sub(" ", text)
    text = text.replace("$", "")
    return re.sub(r"\s+", " ", text).strip()


def terms(text, rules):
    return [name for name, rx in rules.items() if re.search(rx, text, re.I)]


def parse_md(path):
    # 标题与摘要通常在前部；只读前 160K 字符，适用于常见的解析版论文。
    with path.open("r", encoding="utf-8-sig", errors="replace") as f:
        content = f.read(160000)
    sections, headings, current = {}, [], None
    for line in content.splitlines():
        m = HEADING.match(line)
        if m:
            current = clean(m.group(1))
            headings.append(current)
            sections.setdefault(current.lower().replace(" ", ""), [])
        elif current is not None:
            sections[current.lower().replace(" ", "")].append(line)

    title = next((h for h in headings if h.lower().replace(" ", "") not in
                  {"abstract", "articleinfo", "keywords", "references"}), path.stem)
    abstract = clean("\n".join(sections.get("abstract", [])))
    info = "\n".join(sections.get("articleinfo", []))
    match = re.search(r"\bkeywords?\s*:\s*(.*)", info, re.I | re.S)
    keywords = clean(match.group(1)) if match else clean("\n".join(sections.get("keywords", [])))
    heading_text = " ".join(headings)
    has_methods = bool(re.search(
        r"experimental|materials and methods|methodology|preparation|synthesis|fabrication",
        heading_text, re.I))
    has_results = bool(re.search(r"results|discussion|characterization",
                                heading_text, re.I))
    # 不使用全文评分，避免引言中引用他人论文造成错误匹配。
    local = f"{title} {abstract} {keywords}"
    polymers = terms(local, POLYMER)
    fillers = terms(local, FILLER)
    props = terms(local, PROPERTY)
    is_review = bool(re.search(r"\b(review|bibliometric|meta.analysis)\b", title, re.I))

    score = 0
    if re.search(r"(solid|quasi.solid|composite|polymer).{0,30}electrolyte|solid.polymer",
                 local, re.I):
        score += 4
    if "PVDF-HFP" in polymers:
        score += 3
    elif polymers:
        score += 2
    if fillers:
        score += 3
    if "ionic conductivity" in props:
        score += 2
    if has_methods and has_results:
        score += 2
    if re.search(r"lithium.?ion batter|lithium.?metal batter|lithium batter",
                 local, re.I):
        score += 1
    if is_review:
        score -= 8

    tier = "A-优先查看" if score >= 11 else ("B-候选" if score >= 7 else "C-待排查")
    doc_id = path.parent.name
    if doc_id.lower() in {"candidates", "processed"}:
        doc_id = re.sub(r"_\d+$", "", path.stem)
    return {
        "文献编号": doc_id, "标题": title,
        "摘要预览": abstract[:1600] if abstract else "（无明确 ABSTRACT 标题，需人工核对）",
        "关键词": keywords,
        "聚合物基体_候选": "、".join(polymers),
        "填料_候选": "、".join(fillers),
        "性能指标_候选": "、".join(props),
        "有摘要": "是" if abstract else "否",
        "有方法章节": "是" if has_methods else "否",
        "有结果章节": "是" if has_results else "否",
        "疑似综述": "是" if is_review else "否",
        "初筛分数": score, "优先级": tier,
        "Markdown路径": str(path),
    }


def create_html(rows, filename):
    cards = []
    for r in rows:
        esc = lambda x: html.escape(str(x), quote=True)
        meta = (
            f"<p><b>聚合物：</b>{esc(r['聚合物基体_候选'] or '待核对')}"
            f"　<b>填料：</b>{esc(r['填料_候选'] or '待核对')}</p>"
            f"<p><b>性能指标：</b>{esc(r['性能指标_候选'] or '待核对')}</p>"
        )
        href = esc(Path(r["Markdown路径"]).resolve().as_uri())
        cards.append(
            f'<article class="item" data-tier="{esc(r["优先级"][:1])}">'
            f'<small>{esc(r["优先级"])} · {esc(r["文献编号"])} · '
            f'评分 {r["初筛分数"]}</small>'
            f'<h2>{esc(r["标题"])}</h2>{meta}'
            f'<details><summary>查看摘要</summary><p>{esc(r["摘要预览"])}</p></details>'
            f'<p class="foot">方法章节：{r["有方法章节"]}，结果章节：{r["有结果章节"]}，'
            f'疑似综述：{r["疑似综述"]} · <a href="{href}">打开本地 Markdown</a></p>'
            '</article>'
        )
    page = """<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>PolyLitKG 候选文献</title>
<style>body{font:15px/1.6 system-ui,"Microsoft YaHei",sans-serif;background:#f7f9fa;color:#233c49;margin:0}
main{max-width:940px;margin:auto;padding:30px 20px}h1{font-size:27px;margin:0}
.intro{color:#607784;margin:4px 0 22px}
.controls{display:flex;gap:10px;margin-bottom:10px}input,select{border:1px solid #cbd9df;border-radius:8px;
background:white;color:#253b48;padding:11px;font:inherit}input{flex:1;min-width:80px}
.item{border:1px solid #dce6e8;background:white;border-radius:12px;padding:17px 22px;margin:13px 0}
.item h2{font-size:17px;line-height:1.5;margin:6px 0}.item p{margin:5px 0;font-size:13px}
.item small{color:#447368;font-weight:700}summary{cursor:pointer;color:#137389}
details p{margin-top:10px!important;white-space:pre-wrap!important;line-height:1.8!important}
.foot{color:#76848b;font-size:12px!important;margin-top:14px!important}
#count{color:#667783;font-size:13px}a{color:#156e8a} .item[hidden]{display:none}
</style></head><body><main><h1>PolyLitKG · 论文初筛</h1>
<p class="intro">本地 Markdown 摘要目录；评分仅代表机器初筛优先级，不等于论文研究质量</p>
<div class="controls"><input id="q" placeholder="搜索编号、标题、摘要、材料…">
<select id="filter"><option value="">全部</option><option>A</option><option>B</option><option>C</option></select></div>
<p id="count"></p><section>""" + "\n".join(cards) + """</section>
<p class="intro">不连接网络。若浏览器限制打开本地 Markdown，请根据 CSV 中的绝对路径打开。</p>
</main><script>const search=document.querySelector('#q'),filter=document.querySelector('#filter');
const items=[...document.querySelectorAll('.item')],count=document.querySelector('#count');
function update(){let n=0;for(const x of items){let ok=x.textContent.toLowerCase().includes(search.value.toLowerCase())
&&(!filter.value||x.dataset.tier===filter.value);x.hidden=!ok;if(ok)n++;}count.textContent='显示 '+n+' / '+items.length+' 篇';}
search.addEventListener('input',update);filter.addEventListener('change',update);update();
</script></body></html>"""
    filename.write_text(page, encoding="utf-8")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--root", required=True, help="本地已授权批量导出的论文根目录")
    ap.add_argument("--output", help="输出目录，默认 ./outputs/literature_selection")
    args = ap.parse_args()
    root = Path(args.root).resolve()
    if not root.is_dir():
        ap.error(f"找不到根目录：{root}")
    out = Path(args.output).resolve() if args.output else \
        Path.cwd() / "outputs" / "literature_selection"
    out.mkdir(parents=True, exist_ok=True)

    md_files = sorted(root.rglob("*.md"))
    rows, errors = [], []
    for path in md_files:
        # 同目录含 _1.md 时忽略 _2.md / _3.md 等变体。
        m = re.search(r"_(\d+)$", path.stem)
        if m and m.group(1) != "1" and path.with_name(path.stem[:m.start()] + "_1.md").exists():
            continue
        try:
            rows.append(parse_md(path))
        except Exception as exc:
            errors.append(f"{path}: {exc}")
    if not rows:
        ap.error("没有找到可读取的 Markdown；请先获得有权限的批量导出或标题摘要索引")
    rows.sort(key=lambda x: (-x["初筛分数"], x["文献编号"]))
    distinct = {}
    for item in rows:
        distinct.setdefault(item["文献编号"], item)
    rows = list(distinct.values())

    csv_file = out / "candidate_index.csv"
    with csv_file.open("w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    html_file = out / "candidate_preview.html"
    create_html(rows, html_file)
    if errors:
        (out / "index_errors.txt").write_text("\n".join(errors), encoding="utf-8")
    print(f"发现 Markdown {len(md_files)} 个，索引论文 {len(rows)} 篇")
    for name in "ABC":
        print(f"{name} 类候选：{sum(x['优先级'].startswith(name) for x in rows)} 篇")
    print("CSV：", csv_file)
    print("HTML：", html_file)
    print("未调用模型或访问 Neo4j。")


if __name__ == "__main__":
    main()
