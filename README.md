# Smart Data Lake Optimizer
### Healthcare Data Lake with Query Optimization
**Department of AI & ML · Big Data Technologies (AI3621A) · RVCE VIth Semester**

> **Shravyaa S** (1RV23AI093) · **Shreya Mohan** (1RV23AI095)

---

## What this project does

Implements a 3-layer **Medallion Architecture** data lake on chest X-ray metadata (PNEUMONIA / NORMAL labels) and demonstrates that physically reorganizing data by access pattern produces a **2.54x query speedup (60.7% improvement)**.

| Layer | Script | Purpose |
|-------|--------|---------|
| Bronze | `01_bronze_ingestion.py` | Raw X-ray metadata → Parquet |
| Silver | `02_silver_optimizer.py` | SHA-256 hashing + Isolation Forest anomaly removal |
| Gold | `03_gold_consumer.py` | Analytics aggregates |
| Optimizer | `query_optimizer_simple.py` | Flat vs partition-aware benchmark |
| Visualizer | `data_lake_visualizer.py` | 4 Plotly HTML charts |
| Layout proof | `visualize_layout.py` | Before/after physical file layout HTML |
| Dashboard | `optimizer_dashboard.py` | Streamlit dashboard at localhost:8501 |

---

## Getting the full project

The repo contains **only source code**. The `data/` folder is too large for git and is stored separately on Google Drive. You need both.

### Step 1 — Clone the repo

```bash
git clone <repo-url>
cd UpdatedPipeline
```

### Step 2 — Download the data folder from Google Drive

**Link:** `<paste Google Drive folder link here>`

Download the entire `data/` folder and place it inside the project root so the structure looks like this:

```
UpdatedPipeline/
├── data/                        ← place the downloaded folder here
│   ├── bronze_layer/
│   ├── silver_layer/
│   ├── silver_layer_flat/
│   ├── silver_layer_optimized/
│   ├── gold_layer/
│   ├── archive_cold_storage/
│   ├── models/
│   │   └── anomaly_detector.joblib
│   ├── optimization/
│   │   ├── results.json
│   │   └── visualizations/
│   │       ├── file_layout_proof.html
│   │       ├── improvement_summary.html
│   │       ├── medallion_architecture.html
│   │       ├── partition_layout.html
│   │       └── query_heatmap.html
│   ├── source/                  ← raw X-ray images go here
│   ├── governance_lineage.json
│   └── lineage_governance_report.json
├── 01_bronze_ingestion.py
├── 02_silver_optimizer.py
├── 02_save_ml_model.py
├── 03_gold_consumer.py
├── 04_dashboard.py
├── 06_cost_optimizer.py
├── 07_ml_serving_api.py
├── 08_data_explorer.py
├── 09_quality_report.py
├── 11_final_audit.py
├── 12_streamlit_app.py
├── data_lake_visualizer.py
├── optimizer_dashboard.py
├── query_optimizer_simple.py
├── visualize_layout.py
├── run_complete_pipeline.py
├── requirements.txt
└── README.md
```

### Step 3 — Install dependencies

```bash
pip install -r requirements.txt
```

> **Windows note:** PySpark 4.1.1 has a known bug with JDK 21 on Windows (Netty Unix Domain Socket issue). The query optimizer (`query_optimizer_simple.py`) and visualizer scripts use **pandas + pyarrow only** and do not require a JVM. The medallion pipeline scripts (`01`, `02`, `03`) require a working Spark setup.

---

## Running the project

### Option A — Run everything in sequence

```bash
python run_complete_pipeline.py
```

This runs all 5 stages in order and takes approximately 30–45 minutes.

### Option B — Run individual components

```bash
# Medallion pipeline (requires Spark)
python 01_bronze_ingestion.py
python 02_silver_optimizer.py
python 03_gold_consumer.py

# Query optimization benchmark (pandas only, no Spark needed)
python query_optimizer_simple.py        # generates data/optimization/results.json

# Visualizations (pandas only, no Spark needed)
python data_lake_visualizer.py          # generates 4 HTML charts
python visualize_layout.py              # generates file layout proof HTML

# Dashboards
python -m streamlit run optimizer_dashboard.py   # localhost:8501
python -m streamlit run 12_streamlit_app.py      # main dashboard
python 07_ml_serving_api.py                      # ML API
```

### Viewing results without re-running

If you just want to see the output, open these directly in a browser (no server needed):

```
data/optimization/visualizations/file_layout_proof.html
data/optimization/visualizations/improvement_summary.html
data/optimization/visualizations/partition_layout.html
data/optimization/visualizations/query_heatmap.html
data/optimization/visualizations/medallion_architecture.html
```

---

## What's in the data folder (Drive)

| Folder | Contents | Regeneratable? |
|--------|----------|----------------|
| `bronze_layer/` | Raw metadata as Parquet, ~170 part files | Yes — run `01_bronze_ingestion.py` |
| `silver_layer/` | Cleaned + hashed + anomaly-filtered Parquet | Yes — run `02_silver_optimizer.py` |
| `silver_layer_flat/` | 21-file unpartitioned layout for benchmark | Yes — run `query_optimizer_simple.py` |
| `silver_layer_optimized/` | 9-file partition-aware layout for benchmark | Yes — run `query_optimizer_simple.py` |
| `gold_layer/` | Analytics CSV | Yes — run `03_gold_consumer.py` |
| `archive_cold_storage/` | Cold-tiered Parquet files | Yes — run `02_silver_optimizer.py` |
| `models/anomaly_detector.joblib` | Trained Isolation Forest model | Yes — run `02_silver_optimizer.py` |
| `optimization/results.json` | Benchmark results | Yes — run `query_optimizer_simple.py` |
| `optimization/visualizations/` | HTML charts | Yes — run `data_lake_visualizer.py` |
| `source/` | Raw chest X-ray JPEG images | **No** — download from Kaggle (link below) |

> The `source/` folder is not on Drive either. Download the dataset from Kaggle:
> **[Chest X-Ray Images (Pneumonia)](https://www.kaggle.com/datasets/paultimothymooney/chest-xray-pneumonia)**
> Place the images under `data/source/` maintaining the `NORMAL/` and `PNEUMONIA/` subfolders.

---

## Key results

| Metric | Before | After | Change |
|--------|--------|-------|--------|
| Avg query time | 146ms | 57ms | −60.7% |
| P95 latency | 199ms | 96ms | −51.8% |
| Files on disk | 21 | 9 | −57% |
| Mixed files | 1 | 0 | 100% pure partitions |
| Speedup factor | — | 2.54x | — |

---

## Tech stack

- **PySpark** — medallion pipeline (Bronze/Silver/Gold layers)
- **pandas + pyarrow** — query optimizer and visualizations (no JVM required)
- **scikit-learn** — Isolation Forest anomaly detection
- **Streamlit** — interactive dashboards
- **Plotly** — HTML visualizations
- **FastAPI** — ML serving API

---

## Project structure (source files only)

```
Scripts (numbered = pipeline order):
  01_bronze_ingestion.py      Bronze layer ingestion
  02_silver_optimizer.py      Silver layer — cleaning, hashing, anomaly detection
  02_save_ml_model.py         Save trained ML model
  03_gold_consumer.py         Gold layer — analytics aggregates
  04_dashboard.py             Basic dashboard
  06_cost_optimizer.py        Storage cost analysis
  07_ml_serving_api.py        FastAPI ML serving endpoint
  08_data_explorer.py         Data exploration utilities
  09_quality_report.py        Data quality report generator
  11_final_audit.py           Pipeline audit
  12_streamlit_app.py         Main Streamlit dashboard
  12_streamlit.py             Streamlit utilities

Query optimization (no Spark needed):
  query_optimizer_simple.py   Flat vs partitioned benchmark
  data_lake_visualizer.py     Plotly HTML chart generator
  optimizer_dashboard.py      Streamlit optimization dashboard
  visualize_layout.py         Physical file layout before/after proof

Utilities:
  run_complete_pipeline.py    Runs all stages in sequence

Documentation:
  README.md                   This file
  COMPLETED_PROJECT.md        Full project documentation
  EXECUTION_GUIDE.md          Detailed execution steps
  QUICKSTART.md               Quick start guide
  PRESENTATION_GUIDE.md       Presentation notes
  requirements.txt            Python dependencies
```

---

## Notes for teammates

- All scripts assume they are run from the **project root** (`UpdatedPipeline/`), not from inside subfolders.
- The `data/` folder is gitignored — never commit it. Keep it in sync via Drive.
- If you regenerate any data layer, re-upload the updated `data/` folder to Drive and update this README with the new Drive link.
- The `scripts/` subfolder contains an older version of the pipeline scripts. Use the root-level numbered scripts instead.
- The `.claude/` folder (Claude Code settings) is also gitignored — it's local only.