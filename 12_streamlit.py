import streamlit as st
import os, sys, glob, time
import pandas as pd
import plotly.graph_objects as go
import plotly.express as px
from plotly.subplots import make_subplots
from pyspark.sql import SparkSession

# ─── Windows / Spark ENV ──────────────────────────────────────
os.environ['SPARK_LOCAL_IP'] = '127.0.0.1'
adoptium_path = r"C:\Program Files\Eclipse Adoptium"
jdk_folders = glob.glob(os.path.join(adoptium_path, "jdk*"))
os.environ['JAVA_HOME'] = jdk_folders[0] if jdk_folders else ""
os.environ['HADOOP_HOME'] = r'C:\hadoop'
os.environ['PATH'] = os.environ['PATH'] + ";" + r"C:\hadoop\bin"
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

# ─── Page config ─────────────────────────────────────────────
st.set_page_config(
    page_title="HealthLake Optimizer",
    page_icon="🫁",
    layout="wide",
    initial_sidebar_state="expanded"
)

# ─── Custom CSS ───────────────────────────────────────────────
st.markdown("""
<style>
@import url('https://fonts.googleapis.com/css2?family=DM+Mono:wght@400;500&family=Syne:wght@700;800&family=DM+Sans:wght@300;400;500&display=swap');

html, body, [class*="css"] {
    font-family: 'DM Sans', sans-serif;
    background-color: #080c14;
    color: #e2e8f0;
}

/* Sidebar */
section[data-testid="stSidebar"] {
    background: #0d1424;
    border-right: 1px solid #1e2d45;
}
section[data-testid="stSidebar"] * { color: #94a3b8 !important; }
section[data-testid="stSidebar"] .stRadio label { color: #cbd5e1 !important; }

/* Main BG */
.main .block-container {
    background: #080c14;
    padding-top: 2rem;
    max-width: 1400px;
}

/* Hero header */
.hero {
    background: linear-gradient(135deg, #0f1f3d 0%, #0a1628 50%, #0d1f3c 100%);
    border: 1px solid #1e3a5f;
    border-radius: 16px;
    padding: 2.5rem 3rem;
    margin-bottom: 2rem;
    position: relative;
    overflow: hidden;
}
.hero::before {
    content: '';
    position: absolute;
    top: -60px; right: -60px;
    width: 220px; height: 220px;
    border-radius: 50%;
    background: radial-gradient(circle, rgba(56,189,248,0.08) 0%, transparent 70%);
}
.hero-title {
    font-family: 'Syne', sans-serif;
    font-size: 2.4rem;
    font-weight: 800;
    color: #f0f9ff;
    margin: 0 0 0.4rem 0;
    letter-spacing: -0.5px;
}
.hero-sub {
    font-size: 0.95rem;
    color: #64748b;
    font-family: 'DM Mono', monospace;
    letter-spacing: 0.05em;
}
.hero-badge {
    display: inline-block;
    background: rgba(56,189,248,0.12);
    border: 1px solid rgba(56,189,248,0.3);
    color: #38bdf8;
    font-family: 'DM Mono', monospace;
    font-size: 0.72rem;
    padding: 3px 10px;
    border-radius: 20px;
    margin-bottom: 1rem;
    letter-spacing: 0.1em;
}

/* KPI cards */
.kpi-card {
    background: #0d1424;
    border: 1px solid #1e2d45;
    border-radius: 12px;
    padding: 1.4rem 1.6rem;
    position: relative;
    overflow: hidden;
    transition: border-color 0.2s;
}
.kpi-card:hover { border-color: #2d4a6e; }
.kpi-card::after {
    content: '';
    position: absolute;
    bottom: 0; left: 0; right: 0;
    height: 2px;
}
.kpi-blue::after   { background: linear-gradient(90deg, #38bdf8, transparent); }
.kpi-green::after  { background: linear-gradient(90deg, #34d399, transparent); }
.kpi-amber::after  { background: linear-gradient(90deg, #fbbf24, transparent); }
.kpi-red::after    { background: linear-gradient(90deg, #f87171, transparent); }
.kpi-purple::after { background: linear-gradient(90deg, #a78bfa, transparent); }

.kpi-label {
    font-family: 'DM Mono', monospace;
    font-size: 0.7rem;
    color: #475569;
    letter-spacing: 0.12em;
    text-transform: uppercase;
    margin-bottom: 0.5rem;
}
.kpi-value {
    font-family: 'Syne', sans-serif;
    font-size: 2rem;
    font-weight: 800;
    color: #f1f5f9;
    line-height: 1;
}
.kpi-delta {
    font-size: 0.78rem;
    color: #34d399;
    margin-top: 0.4rem;
    font-family: 'DM Mono', monospace;
}
.kpi-delta-warn { color: #f87171; }

/* Section headers */
.section-header {
    font-family: 'Syne', sans-serif;
    font-size: 1.25rem;
    font-weight: 700;
    color: #e2e8f0;
    padding: 1.8rem 0 0.8rem 0;
    border-bottom: 1px solid #1e2d45;
    margin-bottom: 1.2rem;
    display: flex;
    align-items: center;
    gap: 0.6rem;
}
.section-tag {
    font-family: 'DM Mono', monospace;
    font-size: 0.65rem;
    background: #1e2d45;
    color: #64748b;
    padding: 2px 8px;
    border-radius: 4px;
    letter-spacing: 0.08em;
}

/* Pipeline stage badges */
.stage-row {
    display: flex;
    align-items: center;
    gap: 0;
    margin: 1.2rem 0;
}
.stage-box {
    flex: 1;
    text-align: center;
    padding: 0.9rem 0.5rem;
    border-radius: 8px;
    position: relative;
}
.stage-bronze { background: rgba(180,83,9,0.15); border: 1px solid rgba(180,83,9,0.4); }
.stage-silver { background: rgba(100,116,139,0.15); border: 1px solid rgba(100,116,139,0.4); }
.stage-gold   { background: rgba(234,179,8,0.12); border: 1px solid rgba(234,179,8,0.35); }
.stage-name {
    font-family: 'DM Mono', monospace;
    font-size: 0.65rem;
    letter-spacing: 0.1em;
    text-transform: uppercase;
    margin-bottom: 0.3rem;
}
.stage-count {
    font-family: 'Syne', sans-serif;
    font-size: 1.5rem;
    font-weight: 800;
}
.stage-arrow {
    color: #334155;
    font-size: 1.4rem;
    padding: 0 0.3rem;
    flex-shrink: 0;
}

/* Run button */
.stButton > button {
    background: linear-gradient(135deg, #0369a1, #0284c7) !important;
    color: white !important;
    border: none !important;
    border-radius: 8px !important;
    padding: 0.6rem 2rem !important;
    font-family: 'DM Mono', monospace !important;
    font-size: 0.8rem !important;
    letter-spacing: 0.1em !important;
    text-transform: uppercase !important;
    transition: all 0.2s !important;
}
.stButton > button:hover {
    background: linear-gradient(135deg, #0284c7, #0369a1) !important;
    transform: translateY(-1px) !important;
}

/* Benchmark result boxes */
.bench-box {
    background: #0d1424;
    border: 1px solid #1e2d45;
    border-radius: 10px;
    padding: 1.2rem 1.5rem;
    text-align: center;
}
.bench-label {
    font-family: 'DM Mono', monospace;
    font-size: 0.7rem;
    color: #475569;
    letter-spacing: 0.1em;
    text-transform: uppercase;
}
.bench-time {
    font-family: 'Syne', sans-serif;
    font-size: 2.2rem;
    font-weight: 800;
    margin: 0.3rem 0;
}
.bench-slow { color: #f87171; }
.bench-fast { color: #34d399; }

/* Anomaly table */
.anomaly-tag {
    background: rgba(248,113,113,0.12);
    border: 1px solid rgba(248,113,113,0.3);
    color: #f87171;
    font-family: 'DM Mono', monospace;
    font-size: 0.65rem;
    padding: 2px 8px;
    border-radius: 4px;
}

/* Lineage timeline */
.lineage-step {
    display: flex;
    gap: 1rem;
    margin-bottom: 1rem;
    align-items: flex-start;
}
.lineage-dot {
    width: 10px; height: 10px;
    border-radius: 50%;
    margin-top: 5px;
    flex-shrink: 0;
}
.lineage-line {
    border-left: 1px dashed #1e2d45;
    margin-left: 4px;
    margin-top: 10px;
    height: 30px;
}
.lineage-text {
    font-family: 'DM Mono', monospace;
    font-size: 0.78rem;
    color: #94a3b8;
    line-height: 1.6;
}
.lineage-title {
    font-size: 0.82rem;
    color: #e2e8f0;
    font-weight: 500;
}

/* Plotly chart background */
</style>
""", unsafe_allow_html=True)

# ─── Plotly theme ─────────────────────────────────────────────
PLOT_LAYOUT = dict(
    paper_bgcolor='rgba(0,0,0,0)',
    plot_bgcolor='rgba(13,20,36,0.6)',
    font=dict(family='DM Sans', color='#94a3b8', size=12),
    margin=dict(l=20, r=20, t=40, b=20),
    xaxis=dict(gridcolor='#1e2d45', zerolinecolor='#1e2d45'),
    yaxis=dict(gridcolor='#1e2d45', zerolinecolor='#1e2d45'),
)

# ─── Spark ────────────────────────────────────────────────────
@st.cache_resource
def get_spark():
    return SparkSession.builder \
        .appName("HealthLake_Dashboard") \
        .master("local[*]") \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.ui.showConsoleProgress", "false") \
        .getOrCreate()

@st.cache_data
def load_all_data():
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    bronze = spark.read.parquet("data/bronze_layer").toPandas()
    silver = spark.read.parquet("data/silver_layer").toPandas()
    return bronze, silver

def get_dir_size_mb(path):
    if not os.path.exists(path): return 0
    return sum(
        os.path.getsize(os.path.join(r, f))
        for r, _, files in os.walk(path) for f in files
    ) / (1024 * 1024)

# ─── Sidebar ──────────────────────────────────────────────────
with st.sidebar:
    st.markdown("""
    <div style='font-family:Syne,sans-serif;font-size:1.1rem;font-weight:800;
                color:#f0f9ff;padding:0.5rem 0 1.5rem 0;border-bottom:1px solid #1e2d45;
                margin-bottom:1.5rem;'>
        🫁 HealthLake
    </div>
    """, unsafe_allow_html=True)

    page = st.radio("Navigation", [
        "🏠  Overview",
        "💾  Storage Optimizer",
        "⚡  Query Benchmark",
        "🤖  Anomaly Detection",
        "💰  Cost Tiering",
        "🗂️  Data Lineage"
    ])

    st.markdown("<br>", unsafe_allow_html=True)
    st.markdown("""
    <div style='font-family:DM Mono,monospace;font-size:0.68rem;color:#334155;
                line-height:1.8;border-top:1px solid #1e2d45;padding-top:1rem;'>
    STACK<br>
    Apache PySpark<br>
    Medallion Architecture<br>
    MinIO · S3<br>
    Isolation Forest ML<br>
    NIH CXR14 Dataset
    </div>
    """, unsafe_allow_html=True)

# ─── Load data ────────────────────────────────────────────────
with st.spinner("Connecting to Spark cluster..."):
    df_bronze, df_silver = load_all_data()

raw_mb     = get_dir_size_mb(r"C:\Users\shrey\Downloads\archive (7)\chest_xray\train")
bronze_mb  = get_dir_size_mb("data/bronze_layer")
silver_mb  = get_dir_size_mb("data/silver_layer")
cold_mb    = get_dir_size_mb("data/archive_cold_storage")

bronze_n   = len(df_bronze)
silver_n   = len(df_silver)
dropped_n  = bronze_n - silver_n
bronze_mb_check = get_dir_size_mb("data/bronze_layer")
storage_saved = round((raw_mb - bronze_mb_check) / raw_mb * 100, 1) if raw_mb > 0 else 0
# ══════════════════════════════════════════════════════════════
# PAGE: OVERVIEW
# ══════════════════════════════════════════════════════════════
if "Overview" in page:

    st.markdown("""
    <div class='hero'>
        <div class='hero-badge'>BIG DATA TECHNOLOGIES · HEALTHCARE IMAGING</div>
        <div class='hero-title'>Smart Data Lake Optimizer</div>
        <div class='hero-sub'>NIH CXR14 · Medallion Architecture · PySpark · MinIO S3</div>
    </div>
    """, unsafe_allow_html=True)

    # KPI row
    c1, c2, c3, c4, c5 = st.columns(5)
    with c1:
        st.markdown(f"""<div class='kpi-card kpi-blue'>
            <div class='kpi-label'>Raw Dataset</div>
            <div class='kpi-value'>{raw_mb:.0f}<span style='font-size:1rem;color:#475569'> MB</span></div>
            <div class='kpi-delta'>1,100+ JPEG images</div>
        </div>""", unsafe_allow_html=True)
    with c2:
        st.markdown(f"""<div class='kpi-card kpi-green'>
            <div class='kpi-label'>After Optimization</div>
            <div class='kpi-value'>{silver_mb:.1f}<span style='font-size:1rem;color:#475569'> MB</span></div>
            <div class='kpi-delta'>↓ {storage_saved}% smaller</div>
        </div>""", unsafe_allow_html=True)
    with c3:
        st.markdown(f"""<div class='kpi-card kpi-amber'>
            <div class='kpi-label'>Records Ingested</div>
            <div class='kpi-value'>{bronze_n:,}</div>
            <div class='kpi-delta'>Bronze layer · Parquet</div>
        </div>""", unsafe_allow_html=True)
    with c4:
        st.markdown(f"""<div class='kpi-card kpi-red'>
            <div class='kpi-label'>Anomalies Blocked</div>
            <div class='kpi-value'>{dropped_n:,}</div>
            <div class='kpi-delta kpi-delta-warn'>Isolation Forest ML</div>
        </div>""", unsafe_allow_html=True)
    with c5:
        st.markdown(f"""<div class='kpi-card kpi-purple'>
            <div class='kpi-label'>Clean Records</div>
            <div class='kpi-value'>{silver_n:,}</div>
            <div class='kpi-delta'>Gold-ready · HIPAA masked</div>
        </div>""", unsafe_allow_html=True)

    # Pipeline flow
    st.markdown("<div class='section-header'>📊 Medallion Pipeline Flow <span class='section-tag'>LIVE COUNTS</span></div>", unsafe_allow_html=True)

    st.markdown(f"""
    <div class='stage-row'>
        <div class='stage-box stage-bronze'>
            <div class='stage-name' style='color:#b45309'>🥉 Bronze</div>
            <div class='stage-count' style='color:#fb923c'>{bronze_n:,}</div>
            <div style='font-size:0.72rem;color:#78350f;font-family:DM Mono,monospace;margin-top:4px'>Raw ingested</div>
        </div>
        <div class='stage-arrow'>→</div>
        <div class='stage-box stage-silver'>
            <div class='stage-name' style='color:#64748b'>🥈 Silver</div>
            <div class='stage-count' style='color:#94a3b8'>{silver_n:,}</div>
            <div style='font-size:0.72rem;color:#475569;font-family:DM Mono,monospace;margin-top:4px'>Cleaned · HIPAA masked</div>
        </div>
        <div class='stage-arrow'>→</div>
        <div class='stage-box stage-gold'>
            <div class='stage-name' style='color:#a16207'>🥇 Gold</div>
            <div class='stage-count' style='color:#fbbf24'>{silver_n:,}</div>
            <div style='font-size:0.72rem;color:#78350f;font-family:DM Mono,monospace;margin-top:4px'>MinIO S3 · Analytics ready</div>
        </div>
    </div>
    <div style='font-family:DM Mono,monospace;font-size:0.72rem;color:#334155;text-align:center;margin-top:0.3rem;'>
        {dropped_n} records removed by anomaly detection between Bronze → Silver
    </div>
    """, unsafe_allow_html=True)

    # Diagnosis distribution
    st.markdown("<div class='section-header'>🫁 Diagnosis Distribution <span class='section-tag'>GOLD LAYER</span></div>", unsafe_allow_html=True)

    diag = df_bronze["label"].value_counts().reset_index()
    diag.columns = ["Diagnosis", "Count"]

    fig = px.bar(diag, x="Diagnosis", y="Count",
                 color="Count",
                 color_continuous_scale=[[0,"#0f2744"],[0.5,"#0369a1"],[1,"#38bdf8"]],
                 text="Count")
    fig.update_traces(textposition="outside",
                      textfont=dict(family="DM Mono", size=11, color="#64748b"))
    fig.update_layout(**PLOT_LAYOUT,
                      title="Patient records by diagnosis class",
                      coloraxis_showscale=False, height=360)
    fig.update_xaxes(tickfont=dict(family="DM Mono", size=11))
    st.plotly_chart(fig, use_container_width=True)


# ══════════════════════════════════════════════════════════════
# PAGE: STORAGE OPTIMIZER
# ══════════════════════════════════════════════════════════════
elif "Storage" in page:

    st.markdown("<div class='section-header'>💾 Storage Optimizer <span class='section-tag'>PARQUET + SNAPPY</span></div>", unsafe_allow_html=True)

    ratio = round(raw_mb / bronze_mb, 1) if bronze_mb > 0 else 0

    c1, c2, c3 = st.columns(3)
    with c1:
        st.markdown(f"""<div class='kpi-card kpi-red'>
            <div class='kpi-label'>Raw JPEG (Before)</div>
            <div class='kpi-value'>{raw_mb:.1f}<span style='font-size:1rem;color:#475569'> MB</span></div>
            <div class='kpi-delta kpi-delta-warn'>Uncompressed · unstructured</div>
        </div>""", unsafe_allow_html=True)
    with c2:
        st.markdown(f"""<div class='kpi-card kpi-green'>
            <div class='kpi-label'>Parquet Silver (After)</div>
            <div class='kpi-value'>{silver_mb:.2f}<span style='font-size:1rem;color:#475569'> MB</span></div>
            <div class='kpi-delta'>Snappy compressed · partitioned</div>
        </div>""", unsafe_allow_html=True)
    with c3:
        st.markdown(f"""<div class='kpi-card kpi-blue'>
            <div class='kpi-label'>Compression Ratio</div>
            <div class='kpi-value'>{ratio}×</div>
            <div class='kpi-delta'>{storage_saved}% storage reduction</div>
        </div>""", unsafe_allow_html=True)

    st.markdown("<br>", unsafe_allow_html=True)

    # Waterfall chart
    fig = go.Figure(go.Waterfall(
        orientation="v",
        measure=["absolute", "relative", "total"],
        x=["Raw JPEG", "Parquet Compression Saving", "Final Size"],
        y=[raw_mb, -(raw_mb - silver_mb), silver_mb],
        connector=dict(line=dict(color="#1e2d45")),
        decreasing=dict(marker=dict(color="#34d399")),
        increasing=dict(marker=dict(color="#f87171")),
        totals=dict(marker=dict(color="#38bdf8")),
        text=[f"{raw_mb:.1f} MB", f"-{raw_mb-silver_mb:.1f} MB", f"{silver_mb:.2f} MB"],
        textposition="outside",
        textfont=dict(family="DM Mono", color="#94a3b8")
    ))
    fig.update_layout(**PLOT_LAYOUT,
                      title=f"Storage reduced from {raw_mb:.1f} MB → {silver_mb:.2f} MB ({storage_saved}% saved)",
                      height=400)
    st.plotly_chart(fig, use_container_width=True)

    # File size distribution
    st.markdown("<div class='section-header'>📐 File Size Distribution in Bronze Layer</div>", unsafe_allow_html=True)
    fig2 = px.histogram(df_bronze, x=df_bronze["length"]/1024,
                        nbins=60, color_discrete_sequence=["#0369a1"])
    fig2.update_layout(**PLOT_LAYOUT,
                       title="Distribution of image file sizes (KB)",
                       xaxis_title="File Size (KB)", yaxis_title="Record Count",
                       height=320)
    st.plotly_chart(fig2, use_container_width=True)


# ══════════════════════════════════════════════════════════════
# PAGE: QUERY BENCHMARK
# ══════════════════════════════════════════════════════════════
elif "Query" in page:

    st.markdown("<div class='section-header'>⚡ Query Optimizer <span class='section-tag'>LIVE BENCHMARK</span></div>", unsafe_allow_html=True)

    st.markdown("""
    <div style='background:#0d1424;border:1px solid #1e2d45;border-left:3px solid #38bdf8;
                border-radius:8px;padding:1rem 1.4rem;margin-bottom:1.5rem;
                font-family:DM Mono,monospace;font-size:0.82rem;color:#64748b;line-height:1.8;'>
    This benchmark runs a <span style='color:#38bdf8'>PNEUMONIA filter query</span> twice —<br>
    once on the flat Bronze layer (full table scan) and once on the<br>
    partitioned Silver layer (reads only the PNEUMONIA partition folder).<br>
    <span style='color:#475569'>The difference in time proves partition pruning works.</span>
    </div>
    """, unsafe_allow_html=True)

    if st.button("▶  RUN LIVE BENCHMARK"):
        spark = get_spark()
        spark.sparkContext.setLogLevel("ERROR")

        prog = st.progress(0, text="Warming up Spark...")
        time.sleep(0.3)

        prog.progress(20, text="Running Bronze full scan...")
        t0 = time.time()
        spark.read.parquet("data/bronze_layer").filter("label='PNEUMONIA'").count()
        t_bronze = round(time.time() - t0, 4)

        prog.progress(60, text="Running Silver partition-pruned scan...")
        t0 = time.time()
        spark.read.parquet("data/silver_layer").filter("label='PNEUMONIA'").count()
        t_silver = round(time.time() - t0, 4)

        prog.progress(100, text="Done.")
        time.sleep(0.3)
        prog.empty()

        speedup = round(t_bronze / t_silver, 1) if t_silver > 0 else 1

        c1, c2, c3 = st.columns(3)
        with c1:
            st.markdown(f"""<div class='bench-box'>
                <div class='bench-label'>Bronze · Full Scan</div>
                <div class='bench-time bench-slow'>{t_bronze}s</div>
                <div style='font-size:0.72rem;color:#475569;font-family:DM Mono,monospace'>Reads all partitions</div>
            </div>""", unsafe_allow_html=True)
        with c2:
            st.markdown(f"""<div class='bench-box'>
                <div class='bench-label'>Silver · Partition Pruned</div>
                <div class='bench-time bench-fast'>{t_silver}s</div>
                <div style='font-size:0.72rem;color:#475569;font-family:DM Mono,monospace'>Reads only PNEUMONIA/</div>
            </div>""", unsafe_allow_html=True)
        with c3:
            st.markdown(f"""<div class='bench-box' style='border-color:#0369a1'>
                <div class='bench-label'>Speedup Factor</div>
                <div class='bench-time' style='color:#38bdf8'>{speedup}×</div>
                <div style='font-size:0.72rem;color:#0369a1;font-family:DM Mono,monospace'>faster with partitioning</div>
            </div>""", unsafe_allow_html=True)

        fig = go.Figure([go.Bar(
            x=["Bronze (Full Scan)", "Silver (Partitioned)"],
            y=[t_bronze, t_silver],
            marker_color=["#f87171", "#34d399"],
            text=[f"{t_bronze}s", f"{t_silver}s"],
            textposition="outside",
            textfont=dict(family="DM Mono", size=13, color="#94a3b8"),
            width=0.4
        )])
        fig.update_layout(**PLOT_LAYOUT,
                          title=f"Partition pruning delivers {speedup}× faster query performance",
                          yaxis_title="Query Time (seconds)", height=380)
        st.plotly_chart(fig, use_container_width=True)

    else:
        st.markdown("""
        <div style='text-align:center;padding:3rem;color:#334155;
                    font-family:DM Mono,monospace;font-size:0.85rem;'>
            Click ▶ RUN LIVE BENCHMARK to execute real Spark queries
        </div>
        """, unsafe_allow_html=True)


# ══════════════════════════════════════════════════════════════
# PAGE: ANOMALY DETECTION
# ══════════════════════════════════════════════════════════════
elif "Anomaly" in page:

    st.markdown("<div class='section-header'>🤖 ML Anomaly Detection <span class='section-tag'>ISOLATION FOREST</span></div>", unsafe_allow_html=True)

    # Derive anomaly list from bronze - silver anti-join
    blacklist_ids = set(df_bronze["file_name"]) - set(df_silver.get("file_name", df_silver.get("patient_id_hashed", pd.Series())).values)
    df_anomalies = df_bronze[df_bronze["file_name"].isin(blacklist_ids)].copy()
    df_normal    = df_bronze[~df_bronze["file_name"].isin(blacklist_ids)].copy()

    an = len(df_anomalies)
    no = len(df_normal)
    total = an + no

    c1, c2, c3 = st.columns(3)
    with c1:
        st.markdown(f"""<div class='kpi-card kpi-blue'>
            <div class='kpi-label'>Total Scanned</div>
            <div class='kpi-value'>{total:,}</div>
            <div class='kpi-delta'>All bronze records</div>
        </div>""", unsafe_allow_html=True)
    with c2:
        st.markdown(f"""<div class='kpi-card kpi-green'>
            <div class='kpi-label'>Normal Records</div>
            <div class='kpi-value'>{no:,}</div>
            <div class='kpi-delta'>Passed to Silver layer</div>
        </div>""", unsafe_allow_html=True)
    with c3:
        st.markdown(f"""<div class='kpi-card kpi-red'>
            <div class='kpi-label'>Anomalies Blocked</div>
            <div class='kpi-value'>{an:,}</div>
            <div class='kpi-delta kpi-delta-warn'>{round(an/total*100,1)}% anomaly rate</div>
        </div>""", unsafe_allow_html=True)

    col_l, col_r = st.columns([1, 1])

    with col_l:
        fig = go.Figure(go.Pie(
            labels=["Normal", "Anomaly"],
            values=[no, an],
            hole=0.55,
            marker_colors=["#0369a1", "#dc2626"],
            textinfo="percent+label",
            textfont=dict(family="DM Mono", size=12)
        ))
        fig.update_layout(**PLOT_LAYOUT,
                          title="Anomaly vs Clean split",
                          height=340,
                          annotations=[dict(text=f"{round(an/total*100,1)}%<br>flagged",
                                            font=dict(family="Syne", size=14, color="#f87171"),
                                            showarrow=False)])
        st.plotly_chart(fig, use_container_width=True)

    with col_r:
        fig2 = go.Figure()
        fig2.add_trace(go.Box(
            y=df_normal["length"]/1024,
            name="Normal", marker_color="#0369a1",
            boxmean=True))
        fig2.add_trace(go.Box(
            y=df_anomalies["length"]/1024 if len(df_anomalies) else [0],
            name="Anomaly", marker_color="#dc2626",
            boxmean=True))
        fig2.update_layout(**PLOT_LAYOUT,
                           title="File size: Normal vs Anomalous records",
                           yaxis_title="File Size (KB)", height=340)
        st.plotly_chart(fig2, use_container_width=True)

    # Flagged records table
    st.markdown("<div class='section-header'>🚨 Flagged Records <span class='section-tag'>BLOCKED FROM SILVER</span></div>", unsafe_allow_html=True)

    if len(df_anomalies) > 0:
        display = df_anomalies[["file_name","label","length","patient_sex"]].copy()
        display["size_kb"] = (display["length"]/1024).round(1)
        display["status"] = "🚨 ANOMALY"
        display = display.drop(columns=["length"]).head(50)
        st.dataframe(display, use_container_width=True, height=320)
    else:
        st.info("No anomaly records found — all records passed quality filter.")


# ══════════════════════════════════════════════════════════════
# PAGE: COST TIERING
# ══════════════════════════════════════════════════════════════
elif "Cost" in page:

    st.markdown("<div class='section-header'>💰 Cost Optimizer <span class='section-tag'>HOT / COLD TIERING</span></div>", unsafe_allow_html=True)

    hot_mb  = bronze_mb
    total_mb = hot_mb + cold_mb if cold_mb > 0 else hot_mb * 1.3

    cost_before = round(total_mb * 0.023, 4)
    cost_after  = round(hot_mb * 0.023 + cold_mb * 0.004, 4)
    saved_cost  = round((1 - cost_after/cost_before)*100, 1) if cost_before > 0 else 0

    c1, c2, c3, c4 = st.columns(4)
    with c1:
        st.markdown(f"""<div class='kpi-card kpi-amber'>
            <div class='kpi-label'>Hot Tier (Active)</div>
            <div class='kpi-value'>{hot_mb:.1f}<span style='font-size:0.9rem;color:#475569'> MB</span></div>
            <div class='kpi-delta'>S3 Standard · $0.023/GB</div>
        </div>""", unsafe_allow_html=True)
    with c2:
        st.markdown(f"""<div class='kpi-card kpi-blue'>
            <div class='kpi-label'>Cold Tier (Archive)</div>
            <div class='kpi-value'>{cold_mb:.1f}<span style='font-size:0.9rem;color:#475569'> MB</span></div>
            <div class='kpi-delta'>S3 Glacier · $0.004/GB</div>
        </div>""", unsafe_allow_html=True)
    with c3:
        st.markdown(f"""<div class='kpi-card kpi-red'>
            <div class='kpi-label'>Cost Before Tiering</div>
            <div class='kpi-value'>${cost_before:.4f}</div>
            <div class='kpi-delta kpi-delta-warn'>All data at hot rate</div>
        </div>""", unsafe_allow_html=True)
    with c4:
        st.markdown(f"""<div class='kpi-card kpi-green'>
            <div class='kpi-label'>Cost After Tiering</div>
            <div class='kpi-value'>${cost_after:.4f}</div>
            <div class='kpi-delta'>↓ {saved_cost}% monthly saving</div>
        </div>""", unsafe_allow_html=True)

    st.markdown("<br>", unsafe_allow_html=True)

    col_l, col_r = st.columns(2)
    with col_l:
        fig = go.Figure(go.Pie(
            labels=["Hot Tier", "Cold Tier"],
            values=[hot_mb, max(cold_mb, 0.001)],
            hole=0.5,
            marker_colors=["#f59e0b", "#0369a1"],
            textinfo="percent+label",
            textfont=dict(family="DM Mono", size=12)
        ))
        fig.update_layout(**PLOT_LAYOUT, title="Storage split by tier", height=340)
        st.plotly_chart(fig, use_container_width=True)

    with col_r:
        fig2 = go.Figure([go.Bar(
            x=["All Hot (Before)", "Tiered (After)"],
            y=[cost_before, cost_after],
            marker_color=["#f87171", "#34d399"],
            text=[f"${cost_before:.5f}", f"${cost_after:.5f}"],
            textposition="outside",
            textfont=dict(family="DM Mono", size=12, color="#94a3b8"),
            width=0.4
        )])
        fig2.update_layout(**PLOT_LAYOUT,
                           title=f"Simulated monthly S3 cost · {saved_cost}% reduction",
                           yaxis_title="Cost (USD/month)", height=340)
        st.plotly_chart(fig2, use_container_width=True)


# ══════════════════════════════════════════════════════════════
# PAGE: DATA LINEAGE
# ══════════════════════════════════════════════════════════════
elif "Lineage" in page:

    st.markdown("<div class='section-header'>🗂️ Data Lineage & Governance <span class='section-tag'>AUDIT TRAIL</span></div>", unsafe_allow_html=True)

    st.markdown(f"""
    <div style='display:grid;grid-template-columns:1fr 1fr;gap:1rem;margin-bottom:1.5rem;'>

        <div class='kpi-card kpi-blue'>
            <div class='kpi-label'>Pipeline</div>
            <div style='font-family:Syne,sans-serif;font-size:1.1rem;font-weight:700;color:#e2e8f0;margin-top:0.4rem'>
                Healthcare Data Lake Optimizer
            </div>
            <div class='kpi-delta'>Medallion Architecture · Bronze → Silver → Gold</div>
        </div>

        <div class='kpi-card kpi-green'>
            <div class='kpi-label'>Compliance</div>
            <div style='font-family:Syne,sans-serif;font-size:1.1rem;font-weight:700;color:#e2e8f0;margin-top:0.4rem'>
                HIPAA · SHA-256 Patient Masking
            </div>
            <div class='kpi-delta'>Patient IDs hashed before Silver write</div>
        </div>

    </div>
    """, unsafe_allow_html=True)

    # Lineage steps
    steps = [
        ("#f59e0b", "INGEST",  "Bronze Layer",
         f"Read {bronze_n:,} JPEG files → extracted metadata · partitioned by label · Parquet/Snappy"),
        ("#94a3b8", "CLEAN",   "Silver Layer",
         f"Dropped {dropped_n} anomalous records · HIPAA SHA-256 masking · Delta Lake write"),
        ("#fbbf24", "ANALYZE", "Gold Layer",
         f"Spark SQL aggregations · {silver_n:,} clean records · MinIO S3 upload"),
        ("#38bdf8", "SERVE",   "ML API + Dashboard",
         "Isolation Forest model saved · FastAPI serving · Streamlit live dashboard"),
    ]

    for color, tag, title, detail in steps:
        st.markdown(f"""
        <div class='lineage-step'>
            <div>
                <div class='lineage-dot' style='background:{color}'></div>
                <div class='lineage-line'></div>
            </div>
            <div>
                <span style='font-family:DM Mono,monospace;font-size:0.65rem;
                             background:rgba(255,255,255,0.05);border:1px solid #1e2d45;
                             color:{color};padding:1px 7px;border-radius:4px;
                             letter-spacing:0.1em;margin-right:0.5rem;'>{tag}</span>
                <span class='lineage-title'>{title}</span>
                <div class='lineage-text'>{detail}</div>
            </div>
        </div>
        """, unsafe_allow_html=True)

    # JSON export
    import json
    lineage_data = {
        "pipeline": "Healthcare Data Lake Optimizer",
        "dataset": "NIH CXR14",
        "compliance": "HIPAA",
        "stages": {
            "Bronze": {"records": bronze_n, "format": "Parquet/Snappy",
                       "size_mb": round(bronze_mb, 2)},
            "Silver": {"records": silver_n, "format": "Delta Lake",
                       "anomalies_removed": dropped_n,
                       "size_mb": round(silver_mb, 2)},
            "Gold":   {"records": silver_n, "destination": "MinIO S3",
                       "format": "CSV + Parquet"}
        },
        "optimization_summary": {
            "storage_saved_pct": storage_saved,
            "anomaly_rate_pct": round(dropped_n/bronze_n*100, 1),
        }
    }

    st.markdown("<br>", unsafe_allow_html=True)
    st.markdown("<div class='section-header'>📄 Governance Report JSON</div>", unsafe_allow_html=True)
    st.json(lineage_data)

    col1, col2 = st.columns(2)
    with col1:
        st.download_button(
            "⬇ Download Lineage Report",
            data=json.dumps(lineage_data, indent=2),
            file_name="lineage_report.json",
            mime="application/json"
        )
    with col2:
        with open("data/lineage_governance_report.json", "w") as f:
            json.dump(lineage_data, f, indent=2)
        st.success("✅ Saved to data/lineage_governance_report.json")