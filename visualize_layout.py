"""
visualize_layout.py
--------------------
Standalone script — reads silver_layer_flat/ and silver_layer_optimized/
and produces a single HTML file showing the physical record composition
of every parquet file: the "before/after photo" of data reorganization.

Requirements: pandas, pyarrow, pathlib (all already in your environment)
Run:  python visualize_layout.py
Output: data/optimization/visualizations/file_layout_proof.html
"""

import os
import json
from pathlib import Path
import pyarrow.parquet as pq

# ── Config ────────────────────────────────────────────────────────────────────

FLAT_PATH      = "data/silver_layer_flat"
OPTIMIZED_PATH = "data/silver_layer_optimized"
OUT_PATH       = "data/optimization/visualizations/file_layout_proof.html"

PNEUMONIA_COLOR = "#e05c5c"
NORMAL_COLOR    = "#4ec9a0"
BG_DARK         = "#0f1117"
BG_CARD         = "#1a1d27"
BORDER          = "#2a2d3e"

# ── Data collection ───────────────────────────────────────────────────────────

def scan_layout(root: str):
    """
    Walk root, read every .parquet file, return list of dicts:
      { path, short_name, pneumonia, normal, total }
    """
    root = Path(root).resolve()
    files = sorted(root.rglob("*.parquet"))
    records = []
    for f in files:
        try:
            table = pq.ParquetFile(str(f)).read(columns=["label"])
            df = table.to_pandas()
            df["label"] = df["label"].astype(str)
            counts = df["label"].value_counts().to_dict()
            pneumonia = int(counts.get("PNEUMONIA", 0))
            normal    = int(counts.get("NORMAL", 0))
            total     = pneumonia + normal
            # short display name: keep last two path parts
            try:
                parts = f.relative_to(Path(root).resolve()).parts
            except ValueError:
                parts = f.parts[-2:]
            short = "/".join(parts[-2:]) if len(parts) > 1 else parts[0]
            records.append({
                "path":      str(f),
                "short_name": short,
                "pneumonia": pneumonia,
                "normal":    normal,
                "total":     total,
                "pct_p":     round(pneumonia / total * 100, 1) if total else 0,
                "pct_n":     round(normal    / total * 100, 1) if total else 0,
            })
        except Exception as e:
            print(f"  [WARN] Could not read {f}: {e}")
    return records


def total_counts(records):
    p = sum(r["pneumonia"] for r in records)
    n = sum(r["normal"]    for r in records)
    return p, n

# ── HTML generation ───────────────────────────────────────────────────────────

def file_bar(rec, max_total):
    """Render one horizontal stacked bar for a single file."""
    p_w  = rec["pct_p"]
    n_w  = rec["pct_n"]
    name = rec["short_name"]
    p    = rec["pneumonia"]
    n    = rec["normal"]

    # "purity" badge
    if rec["pct_p"] >= 95:
        badge = f'<span class="badge pure-p">PURE P</span>'
    elif rec["pct_n"] >= 95:
        badge = f'<span class="badge pure-n">PURE N</span>'
    else:
        badge = f'<span class="badge mixed">MIXED</span>'

    return f"""
    <div class="file-row">
      <div class="file-name">{name}</div>
      <div class="bar-wrap" title="PNEUMONIA: {p}  NORMAL: {n}">
        <div class="bar-seg seg-p" style="width:{p_w}%"></div>
        <div class="bar-seg seg-n" style="width:{n_w}%"></div>
      </div>
      <div class="file-stats">{badge} <span class="counts">{p}P / {n}N</span></div>
    </div>"""


def build_panel(title, subtitle, records, accent, icon):
    max_total = max((r["total"] for r in records), default=1)
    bars = "\n".join(file_bar(r, max_total) for r in records)
    p_total, n_total = total_counts(records)
    mixed = sum(1 for r in records if r["pct_p"] < 95 and r["pct_n"] < 95)
    pure  = len(records) - mixed

    return f"""
    <div class="panel">
      <div class="panel-header" style="border-left:4px solid {accent}">
        <div class="panel-icon">{icon}</div>
        <div>
          <div class="panel-title">{title}</div>
          <div class="panel-sub">{subtitle}</div>
        </div>
      </div>
      <div class="panel-stats">
        <div class="stat"><span class="stat-val">{len(records)}</span><span class="stat-lbl">files</span></div>
        <div class="stat"><span class="stat-val" style="color:{PNEUMONIA_COLOR}">{p_total:,}</span><span class="stat-lbl">PNEUMONIA</span></div>
        <div class="stat"><span class="stat-val" style="color:{NORMAL_COLOR}">{n_total:,}</span><span class="stat-lbl">NORMAL</span></div>
        <div class="stat"><span class="stat-val" style="color:#f0a500">{mixed}</span><span class="stat-lbl">mixed files</span></div>
        <div class="stat"><span class="stat-val" style="color:#7ec8e3">{pure}</span><span class="stat-lbl">pure files</span></div>
      </div>
      <div class="bar-legend">
        <span class="leg-dot" style="background:{PNEUMONIA_COLOR}"></span>PNEUMONIA &nbsp;&nbsp;
        <span class="leg-dot" style="background:{NORMAL_COLOR}"></span>NORMAL
      </div>
      <div class="files-list">{bars}</div>
    </div>"""


def build_html(flat_records, opt_records):
    flat_panel = build_panel(
        "BEFORE — Flat Layout",
        "Records scattered across files with no regard for label",
        flat_records,
        "#e05c5c",
        "⚠"
    )
    opt_panel = build_panel(
        "AFTER — Partition-Aware Layout",
        "Records clustered by diagnosis label — pure files per partition",
        opt_records,
        "#4ec9a0",
        "✓"
    )

    f_files  = len(flat_records)
    o_files  = len(opt_records)
    f_mixed  = sum(1 for r in flat_records if r["pct_p"] < 95 and r["pct_n"] < 95)
    o_mixed  = sum(1 for r in opt_records  if r["pct_p"] < 95 and r["pct_n"] < 95)
    files_saved = f_files - o_files
    io_reduction = round((1 - o_files / f_files) * 100) if f_files else 0

    summary_cards = f"""
    <div class="summary-bar">
      <div class="sum-card">
        <div class="sum-val">{f_files} → {o_files}</div>
        <div class="sum-lbl">Files on disk</div>
      </div>
      <div class="sum-card highlight">
        <div class="sum-val">{f_mixed} → {o_mixed}</div>
        <div class="sum-lbl">Mixed files</div>
      </div>
      <div class="sum-card highlight">
        <div class="sum-val">~{io_reduction}%</div>
        <div class="sum-lbl">I/O reduction for label queries</div>
      </div>
      <div class="sum-card">
        <div class="sum-val">{files_saved} fewer</div>
        <div class="sum-lbl">Files read per diagnosis query</div>
      </div>
    </div>"""

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>File Layout Proof — Before vs After</title>
<style>
  @import url('https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;600&family=IBM+Plex+Sans:wght@300;400;600&display=swap');

  *, *::before, *::after {{ box-sizing: border-box; margin: 0; padding: 0; }}

  body {{
    background: {BG_DARK};
    color: #c8ccd8;
    font-family: 'IBM Plex Sans', monospace;
    min-height: 100vh;
    padding: 32px 24px;
  }}

  h1 {{
    font-family: 'IBM Plex Mono', monospace;
    font-size: 1.1rem;
    font-weight: 600;
    letter-spacing: 0.15em;
    text-transform: uppercase;
    color: #e8eaf0;
    margin-bottom: 4px;
  }}
  .subtitle {{
    font-size: 0.8rem;
    color: #666;
    letter-spacing: 0.05em;
    margin-bottom: 28px;
  }}

  /* Summary bar */
  .summary-bar {{
    display: flex;
    gap: 12px;
    flex-wrap: wrap;
    margin-bottom: 28px;
  }}
  .sum-card {{
    background: {BG_CARD};
    border: 1px solid {BORDER};
    border-radius: 8px;
    padding: 14px 20px;
    flex: 1;
    min-width: 140px;
  }}
  .sum-card.highlight {{
    border-color: #3a4a6a;
    background: #141824;
  }}
  .sum-val {{
    font-family: 'IBM Plex Mono', monospace;
    font-size: 1.4rem;
    font-weight: 600;
    color: #e8eaf0;
  }}
  .sum-lbl {{
    font-size: 0.72rem;
    color: #666;
    margin-top: 4px;
    text-transform: uppercase;
    letter-spacing: 0.08em;
  }}

  /* Two-panel grid */
  .grid {{
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 20px;
  }}
  @media (max-width: 900px) {{ .grid {{ grid-template-columns: 1fr; }} }}

  .panel {{
    background: {BG_CARD};
    border: 1px solid {BORDER};
    border-radius: 10px;
    padding: 20px;
  }}
  .panel-header {{
    display: flex;
    align-items: flex-start;
    gap: 14px;
    padding-left: 14px;
    margin-bottom: 16px;
  }}
  .panel-icon {{
    font-size: 1.4rem;
    line-height: 1;
    margin-top: 2px;
  }}
  .panel-title {{
    font-family: 'IBM Plex Mono', monospace;
    font-size: 0.85rem;
    font-weight: 600;
    color: #e8eaf0;
    text-transform: uppercase;
    letter-spacing: 0.1em;
  }}
  .panel-sub {{
    font-size: 0.75rem;
    color: #555;
    margin-top: 3px;
  }}

  /* Mini stat row */
  .panel-stats {{
    display: flex;
    gap: 16px;
    flex-wrap: wrap;
    margin-bottom: 14px;
    padding: 12px 14px;
    background: #0f1117;
    border-radius: 6px;
  }}
  .stat {{ display: flex; flex-direction: column; align-items: center; }}
  .stat-val {{ font-family: 'IBM Plex Mono', monospace; font-size: 1.1rem; font-weight: 600; color: #e8eaf0; }}
  .stat-lbl {{ font-size: 0.65rem; color: #555; text-transform: uppercase; letter-spacing: 0.07em; margin-top: 2px; }}

  /* Legend */
  .bar-legend {{
    font-size: 0.72rem;
    color: #666;
    margin-bottom: 10px;
    display: flex;
    align-items: center;
    gap: 4px;
  }}
  .leg-dot {{
    display: inline-block;
    width: 10px; height: 10px;
    border-radius: 2px;
  }}

  /* File rows */
  .files-list {{ display: flex; flex-direction: column; gap: 6px; }}
  .file-row {{
    display: grid;
    grid-template-columns: 200px 1fr auto;
    align-items: center;
    gap: 10px;
  }}
  .file-name {{
    font-family: 'IBM Plex Mono', monospace;
    font-size: 0.68rem;
    color: #8890a0;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }}
  .bar-wrap {{
    height: 18px;
    background: #0f1117;
    border-radius: 3px;
    overflow: hidden;
    display: flex;
    cursor: default;
  }}
  .bar-seg {{
    height: 100%;
    transition: width 0.3s ease;
  }}
  .seg-p {{ background: {PNEUMONIA_COLOR}; }}
  .seg-n {{ background: {NORMAL_COLOR}; }}

  .file-stats {{
    display: flex;
    align-items: center;
    gap: 6px;
    white-space: nowrap;
  }}
  .badge {{
    font-family: 'IBM Plex Mono', monospace;
    font-size: 0.6rem;
    font-weight: 600;
    padding: 2px 5px;
    border-radius: 3px;
    text-transform: uppercase;
    letter-spacing: 0.05em;
  }}
  .pure-p  {{ background: rgba(224,92,92,0.2);  color: {PNEUMONIA_COLOR}; }}
  .pure-n  {{ background: rgba(78,201,160,0.2); color: {NORMAL_COLOR}; }}
  .mixed   {{ background: rgba(240,165,0,0.15); color: #f0a500; }}
  .counts  {{ font-size: 0.65rem; color: #555; font-family: 'IBM Plex Mono', monospace; }}

  .footer {{
    margin-top: 28px;
    font-size: 0.7rem;
    color: #333;
    text-align: center;
    letter-spacing: 0.05em;
  }}
</style>
</head>
<body>
  <h1>Physical File Layout — Before &amp; After Optimization</h1>
  <p class="subtitle">Healthcare Data Lake · BDT Lab · RVCE VIth Sem · Each bar = one .parquet file on disk · Width = record composition</p>

  {summary_cards}

  <div class="grid">
    {flat_panel}
    {opt_panel}
  </div>

  <p class="footer">Generated by visualize_layout.py · Data read directly from silver_layer_flat/ and silver_layer_optimized/</p>
</body>
</html>"""

# ── Entry point ───────────────────────────────────────────────────────────────

def main():
    for path in [FLAT_PATH, OPTIMIZED_PATH]:
        if not os.path.exists(path):
            print(f"[ERROR] Folder not found: {path}")
            print("  Make sure you've run query_optimizer_simple.py at least once first.")
            return

    print("Scanning flat layout...")
    flat_records = scan_layout(FLAT_PATH)
    print(f"  Found {len(flat_records)} files")

    print("Scanning optimized layout...")
    opt_records = scan_layout(OPTIMIZED_PATH)
    print(f"  Found {len(opt_records)} files")

    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    html = build_html(flat_records, opt_records)
    with open(OUT_PATH, "w", encoding="utf-8") as f:
        f.write(html)

    print(f"\n[OK] File layout proof saved to: {OUT_PATH}")
    print("     Open it in your browser — no server needed.")


if __name__ == "__main__":
    main()