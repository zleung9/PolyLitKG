# PolyLitKG-E2E · 现在只看这里

## 日常只需要打开

- `polylitkg_review.html` / `polylitkg_review.py`：可视化人工核验。
- `input/processed/`：15 篇原始论文（PDF、MD、解析 JSON、图片），**不能删**。
- `src/`：现行 Python 程序（预处理 → 定位 → 语义规划 → Review V2）。
- `outputs/normalized_simulated/`：002、267 **模拟**图谱（每篇 2 个 JSON）。
- `outputs/normalized/`：将来真正调用 LLM 后的正式图谱；不存在时无需创建。
- `outputs/review_annotations/`：人工核验标注；有数据时保留。

## 正常不需要打开但程序需要的目录

- `outputs/prepared_general/` 和 `outputs/positioned_general/`：给真实 LLM 语义规划提供已校验的结构和原文位置。
- `.venv/`：Python 环境，隐藏但未删除。

## 常用命令（PowerShell）

启动人工核验：
```powershell
.\.venv\Scripts\python.exe .\polylitkg_review.py --root .
```

只检查是否识别到模拟档案：
```powershell
.\.venv\Scripts\python.exe .\polylitkg_review.py --root . --check
```

267 预处理（无写入）：
```powershell
.\.venv\Scripts\python.exe .\src\prepare_processed_paper_general.py .\input\processed\polymer_fluorinated_267 --dry-run
```

267 语义规划（无模型调用）：
```powershell
.\.venv\Scripts\python.exe .\src\semantic_plan_general.py --paper 267
```

注意：002 与 267 目前的 `normalized_simulated` 仅用于研究演示，**不得标记为正式 LLM 结果或直接进入可信生产图谱**。
