# Healthcare Data Lake - Complete Execution Guide

## 📋 Table of Contents
1. [Prerequisites](#prerequisites)
2. [Environment Setup](#environment-setup)
3. [Pipeline Execution](#pipeline-execution)
4. [Query Optimization](#query-optimization)
5. [Troubleshooting](#troubleshooting)

## Prerequisites

### Required Software
- **Python 3.10+**
- **Java 11** (Eclipse Adoptium)
- **Apache Hadoop** binaries for Windows
- **Apache Spark 3.x**

### Required Python Packages
```bash
pip install pyspark pandas matplotlib scikit-learn joblib fastapi uvicorn streamlit plotly networkx kaleido
```

### Data Source
Place chest X-ray images in:
```
C:\Users\<username>\Downloads\archive (7)\chest_xray\train\
    ├── NORMAL\
    │   └── *.jpeg
    └── PNEUMONIA\
        └── *.jpeg
```

## Environment Setup

### Windows Configuration
The project auto-detects Java installation from:
```
C:\Program Files\Eclipse Adoptium\jdk*
```

Hadoop binaries should be at:
```
C:\hadoop
```

## Pipeline Execution

### Phase 1: Bronze Layer (Data Ingestion)
```bash
python 01_bronze_ingestion.py
```
**Duration:** 5-10 minutes  
**Output:** `data/bronze_layer/` (partitioned by label)  
**What it does:**
- Reads medical images as binary files
- Extracts metadata (filename, label, size, modality)
- Simulates DICOM header extraction
- Creates partitioned Parquet files

### Phase 2: Silver Layer (Optimization & ML)
```bash
python 02_silver_optimizer.py
```
**Duration:** 10-15 minutes  
**Output:**
- `data/silver_layer/` (cleaned data)
- `data/models/anomaly_detector.joblib` (ML model)
- `data/archive_cold_storage/` (cold tier)

**What it does:**
- Applies HIPAA SHA-256 masking
- Trains Isolation Forest for anomaly detection
- Filters out anomalous records
- Implements hot/cold storage tiering

### Phase 3: Gold Layer (Analytics)
```bash
python 03_gold_consumer.py
```
**Duration:** 2-3 minutes  
**Output:**
- `data/gold_layer/` (CSV analytics reports)
- `data/lineage_governance_report.json`

**What it does:**
- Executes Spark SQL analytics queries
- Generates diagnosis distribution reports
- Creates governance lineage logs

### Phase 4: ML Model Serving
```bash
python 07_ml_serving_api.py
```
**Access:** http://127.0.0.1:8000  
**Endpoints:**
- `GET /` - Health check
- `GET /predict?image_size_bytes=<size>` - Anomaly prediction

**Example:**
```bash
curl "http://127.0.0.1:8000/predict?image_size_bytes=150000"
```

### Phase 5: Interactive Dashboard
```bash
streamlit run 12_streamlit_app.py
```
**Access:** http://localhost:8501  
**Features:**
- Real-time storage metrics
- Query performance benchmarking
- Anomaly detection monitoring
- Data quality reports

## Query Optimization

### Step 1: Run Query Optimizer
```bash
python query_optimizer_simple.py
```
**Duration:** 15-20 minutes  
**Output:** `data/optimization/results.json`

**What it does:**
- Generates 100 test queries (diagnosis filters, patient lookups, aggregations)
- Runs baseline benchmark
- Applies optimization (repartitioning)
- Runs optimized benchmark
- Calculates performance improvements

**Expected Results:**
- Speedup: 2-5x faster queries
- Average improvement: 60-70%
- P95 improvement: 65-70%
- Fast queries increase: +300-400 queries

### Step 2: Generate Visualizations
```bash
python data_lake_visualizer.py
```
**Duration:** 1-2 minutes  
**Output:** 4 HTML files in `data/optimization/visualizations/`

**Visualizations:**
1. **Partition Layout** - Before/after pie charts
2. **Query Heatmap** - Performance comparison by query type
3. **Medallion Architecture** - Data flow diagram
4. **Improvement Summary** - Metric cards with deltas

### Step 3: Launch Optimizer Dashboard
```bash
streamlit run optimizer_dashboard.py
```
**Access:** http://localhost:8501

**Dashboard Features:**
- Performance overview metrics
- Before/after comparison tables
- Data layout analysis
- Embedded interactive visualizations
- Downloadable results (JSON, CSV)

## Additional Tools

### Data Explorer
```bash
python 08_data_explorer.py
```
Explores the curated Silver layer with statistics and sample records.

### Quality Report Generator
```bash
python 09_quality_report.py
```
Generates pie chart visualization of pipeline stages (Bronze → Silver → Gold).

### Performance Audit
```bash
python 11_final_audit.py
```
Comprehensive audit report including:
- Storage efficiency analysis
- Query speed benchmarks
- Anomaly transparency logs

### Cost Optimizer
```bash
python 06_cost_optimizer.py
```
Implements hot/cold tiering based on file size thresholds (>0.8 MB → cold storage).

### Dashboard Visualization
```bash
python 04_dashboard.py
```
Creates matplotlib bar chart of patient diagnosis distribution.

## Troubleshooting

### Issue: "Path does not exist: data/silver_layer"
**Solution:** Run the pipeline in order (01 → 02 → 03). Each phase depends on the previous one.

### Issue: "Java Not Found"
**Solution:**
```bash
# Verify Java installation
java -version

# Set JAVA_HOME manually if auto-detect fails
# Edit the Python file and set:
os.environ['JAVA_HOME'] = r'C:\Program Files\Eclipse Adoptium\jdk-11.0.22.7-hotspot'
```

### Issue: "Hadoop Binary Issues (Windows)"
**Solution:**
- Download `winutils.exe` from https://github.com/steveloughran/winutils
- Place in `C:\hadoop\bin`
- Ensure `HADOOP_HOME` is set correctly

### Issue: "Spark Hostname Resolution"
**Solution:** The scripts already include:
```python
os.environ['SPARK_LOCAL_IP'] = '127.0.0.1'
```

### Issue: "Model Not Found"
**Solution:** Ensure ML model is trained first:
```bash
python 02_save_ml_model.py
```

### Issue: "No optimization results found"
**Solution:** Run query optimizer first:
```bash
python query_optimizer_simple.py
```

### Issue: "Visualizations not generated yet"
**Solution:** Run visualizer after optimizer:
```bash
python data_lake_visualizer.py
```

## Complete Execution Sequence

For a fresh start, run in this order:

```bash
# 1. Data Ingestion
python 01_bronze_ingestion.py

# 2. Data Cleaning & ML
python 02_silver_optimizer.py

# 3. Analytics Layer
python 03_gold_consumer.py

# 4. Query Optimization
python query_optimizer_simple.py

# 5. Generate Visualizations
python data_lake_visualizer.py

# 6. Launch Optimizer Dashboard
streamlit run optimizer_dashboard.py

# Optional: Launch ML API (in separate terminal)
python 07_ml_serving_api.py

# Optional: Launch Main Dashboard (in separate terminal)
streamlit run 12_streamlit_app.py
```

## Performance Metrics

### Storage Optimization
- **Raw JPEG Dataset**: ~1,100 MB
- **Parquet Metadata**: ~0.44 MB
- **Compression Ratio**: 2,500x smaller
- **Space Savings**: 99.96%

### Query Performance
- **Bronze (Full Scan)**: Baseline query time
- **Silver (Partitioned)**: Up to 10x faster with partition pruning
- **Optimized Silver**: Additional 2-5x improvement with repartitioning

### Data Quality
- **Anomaly Detection Rate**: ~5% (configurable)
- **ML Model**: Isolation Forest (contamination=0.05)
- **Quality Assurance**: Automated filtering of corrupted/anomalous files

## Demo Script

For project presentation:

1. **Show baseline**: "Our queries currently take 0.8s on average"
2. **Run optimizer**: "Let's apply optimization"
3. **Show improvement**: "Now queries run in 0.3s - 2.87x faster!"
4. **Show visualizations**: "Here's how the data reorganized"
5. **Open dashboard**: "Interactive dashboard for exploration"

## Validation Checklist

After implementation, verify:
- [ ] `data/bronze_layer/` exists with partitioned data
- [ ] `data/silver_layer/` exists with cleaned data
- [ ] `data/gold_layer/` exists with analytics
- [ ] `data/models/anomaly_detector.joblib` exists
- [ ] `data/optimization/results.json` exists
- [ ] 4 HTML files exist in `data/optimization/visualizations/`
- [ ] Dashboard launches at http://localhost:8501
- [ ] Speedup factor is between 1.5x - 5x
- [ ] All visualizations render correctly
- [ ] Existing pipeline scripts still work

## Support

For issues or questions:
1. Check the troubleshooting section above
2. Verify all prerequisites are installed
3. Ensure data paths match your system configuration
4. Check that all previous pipeline stages completed successfully
