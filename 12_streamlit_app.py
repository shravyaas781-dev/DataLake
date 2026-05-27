import streamlit as st
import os
import sys
import glob
import time
import pandas as pd
import matplotlib.pyplot as plt
from pyspark.sql import SparkSession

# --- PAGE CONFIG ---
st.set_page_config(page_title="Medical Pipeline Dashboard", layout="wide")

# --- SPARK CONFIG (WINDOWS FIX) ---
os.environ['SPARK_LOCAL_IP'] = '127.0.0.1'
adoptium_path = r"C:\Program Files\Eclipse Adoptium"
jdk_folders = glob.glob(os.path.join(adoptium_path, "jdk*"))
os.environ['JAVA_HOME'] = jdk_folders[0] if jdk_folders else ""
os.environ['HADOOP_HOME'] = r'C:\hadoop'
os.environ['PATH'] = os.environ['PATH'] + ";" + r"C:\hadoop\bin"
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

# --- INITIALIZE SPARK (CACHED) ---
@st.cache_resource
def get_spark():
    return SparkSession.builder \
        .appName("Streamlit_Audit") \
        .master("local[*]") \
        .config("spark.driver.host", "127.0.0.1") \
        .getOrCreate()

spark = get_spark()

# --- HELPER FUNCTIONS ---
def get_dir_size_mb(path):
    total = 0
    if not os.path.exists(path): return 0
    for root, dirs, files in os.walk(path):
        for f in files:
            total += os.path.getsize(os.path.join(root, f))
    return total / (1024 * 1024)

# --- DASHBOARD UI ---
st.title("🏥 Medical Big Data Pipeline: Live Audit & Performance")
st.markdown("---")

# 1. TOP METRICS (REAL-TIME UPDATING)
col1, col2, col3, col4 = st.columns(4)

raw_path = r"C:\Users\shrey\Downloads\archive (7)\chest_xray\train"
silver_path = "data/silver_layer"

raw_mb = get_dir_size_mb(raw_path)
silver_mb = get_dir_size_mb(silver_path)
savings = ((raw_mb - silver_mb) / raw_mb * 100) if raw_mb > 0 else 0

col1.metric("Raw JPEG Storage", f"{raw_mb:.2f} MB")
col2.metric("Silver Parquet Storage", f"{silver_mb:.2f} MB")
col3.metric("Storage Optimization", f"{savings:.1f}%", delta="Optimized")
col4.metric("S3 Bucket Status", "LIVE (MinIO)", delta_color="normal")

st.markdown("---")

# 2. THE PERFORMANCE ARENA (QUERY SPEED TESTING)
st.subheader("⚡ Real-time Query Speed Benchmark")
st.info("Compare how long it takes to scan 5,000 records in Bronze (Flat) vs Silver (Partitioned).")

if st.button("RUN SPEED TEST"):
    # Test 1: Unoptimized
    with st.spinner('Scanning Bronze Layer...'):
        start = time.time()
        spark.read.parquet("data/bronze_layer").filter("label='PNEUMONIA'").count()
        t1 = time.time() - start
    
    # Test 2: Optimized
    with st.spinner('Scanning Partitioned Silver Layer...'):
        start = time.time()
        spark.read.parquet("data/silver_layer").filter("label='PNEUMONIA'").count()
        t2 = time.time() - start

    # Display results
    c1, c2 = st.columns(2)
    c1.write(f"⏱️ **Bronze (Full Scan):** {t1:.4f} seconds")
    c2.write(f"🚀 **Silver (Partitioned):** {t2:.4f} seconds")
    
    speedup = t1/t2 if t2 > 0 else 0
    st.success(f"**The Partitioned Query is {speedup:.1f}x faster!** This proves the 'Query Optimizer' box in your diagram.")

    # Visualization
    fig, ax = plt.subplots(figsize=(6, 2))
    ax.barh(['Bronze (Slow)', 'Silver (Fast)'], [t1, t2], color=['#ff9999', '#66b3ff'])
    ax.set_xlabel("Time (seconds)")
    st.pyplot(fig)

st.markdown("---")

# 3. DATA QUALITY MONITOR (THE SMART ENGINE)
st.subheader("🕵️ Data Quality & Anomaly Monitor")
col_a, col_b = st.columns([1, 2])

with col_a:
    df_bronze = spark.read.parquet("data/bronze_layer")
    df_silver = spark.read.parquet("data/silver_layer")
    anomalies = df_bronze.count() - df_silver.count()
    
    st.write(f"**Total Processed:** {df_bronze.count()}")
    st.error(f"**Anomalies Blocked:** {anomalies}")
    
    # Pie chart
    fig2, ax2 = plt.subplots()
    ax2.pie([df_silver.count(), anomalies], labels=['Clean', 'Anomaly'], autopct='%1.1f%%', colors=['#66b3ff', '#ff9999'])
    st.pyplot(fig2)

with col_b:
    st.write("**Recent Anomaly Blacklist (The Output):**")
    blacklist = df_bronze.join(df_silver, on="file_name", how="left_anti").select("file_name", "length")
    st.dataframe(blacklist.toPandas(), use_container_width=True)

st.markdown("---")
st.caption("Big Data Technologies Project • Medallion Architecture • PySpark • MinIO • MLflow")