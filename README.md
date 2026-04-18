# 🏥 Healthcare Data Lake Optimizer

A production-grade Big Data pipeline implementing the **Medallion Architecture** (Bronze-Silver-Gold) for processing medical imaging data with enterprise-level optimization, ML-based anomaly detection, and HIPAA compliance.

## 📋 Project Overview

This project demonstrates a complete end-to-end Big Data solution for healthcare imaging data, processing **5,216 chest X-ray images** from the NIH CXR14 dataset through a multi-layered data lake architecture with intelligent optimization at each stage.

### 🎯 Key Features

- **Medallion Architecture**: Bronze → Silver → Gold data layers
- **ML Anomaly Detection**: Isolation Forest algorithm (5% contamination threshold)
- **HIPAA Compliance**: SHA-256 patient ID hashing for de-identification
- **Storage Optimization**: 68% reduction through Parquet/Snappy compression
- **Query Performance**: 3-5x faster queries via partition pruning
- **Cost Optimization**: Hot/Cold storage tiering simulation
- **Real-time API**: FastAPI-based ML model serving
- **Interactive Dashboard**: Streamlit visualization with live metrics
- **Data Governance**: Complete lineage tracking and audit trails

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                    RAW DATA INGESTION                           │
│              NIH CXR14 Dataset (1,100+ JPEG Images)             │
└────────────────────────┬────────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────────┐
│  🥉 BRONZE LAYER (Raw Zone)                                     │
│  • Binary file ingestion                                        │
│  • Metadata extraction (DICOM simulation)                       │
│  • Parquet format with Snappy compression                       │
│  • Partitioned by diagnosis label                               │
│  Records: 5,216 | Size: 0.44 MB                                 │
└────────────────────────┬────────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────────┐
│  🥈 SILVER LAYER (Curated Zone)                                 │
│  • HIPAA masking (SHA-256 hashing)                              │
│  • ML anomaly detection (Isolation Forest)                      │
│  • Delta Lake ACID transactions                                 │
│  • Quality filtering & validation                               │
│  Records: 4,955 | Anomalies Removed: 261 | Size: 0.14 MB       │
└────────────────────────┬────────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────────┐
│  🥇 GOLD LAYER (Consumption Zone)                               │
│  • Spark SQL analytics                                          │
│  • MinIO S3 storage                                             │
│  • Dashboard-ready aggregations                                 │
│  • Data lineage & governance logs                               │
│  Records: 4,955 | Format: CSV + Parquet                         │
└─────────────────────────────────────────────────────────────────┘
```

---

## 🛠️ Technology Stack

| Component | Technology |
|-----------|-----------|
| **Big Data Processing** | Apache PySpark 3.5.0 |
| **Storage Format** | Delta Lake, Parquet (Snappy) |
| **Machine Learning** | Scikit-learn (Isolation Forest) |
| **Object Storage** | MinIO (S3-compatible) |
| **API Framework** | FastAPI + Uvicorn |
| **Visualization** | Streamlit, Plotly, Matplotlib |
| **Data Governance** | Custom lineage tracking (JSON) |
| **Compliance** | HIPAA de-identification (SHA-256) |

---

## 📂 Project Structure

```
medical_pipeline/
├── 01_bronze_ingestion.py      # Raw data ingestion & metadata extraction
├── 02_silver_optimizer.py      # HIPAA masking, ML training, Delta Lake
├── 02_save_ml_model.py         # Standalone ML model training
├── 03_gold_consumer.py         # S3 upload, SQL analytics, lineage
├── 04_dashboard.py             # Matplotlib visualization
├── 06_cost_optimizer.py        # Hot/Cold storage tiering
├── 07_ml_serving_api.py        # FastAPI anomaly detection service
├── 08_data_explorer.py         # Silver layer exploration
├── 09_quality_report.py        # Quality audit visualization
├── 11_final_audit.py           # Performance benchmarking
├── 12_streamlit.py             # Advanced Streamlit dashboard
├── 12_streamlit_app.py         # Simple Streamlit dashboard
├── requirements.txt            # Python dependencies
└── data/
    ├── bronze_layer/           # Partitioned Parquet files
    ├── silver_layer/           # Delta Lake tables
    ├── gold_layer/             # Analytics CSV outputs
    ├── models/                 # Trained ML models
    └── archive_cold_storage/   # Cost-optimized cold tier
```

---

## 🚀 Installation & Setup

### Prerequisites

1. **Java JDK 11** (Eclipse Adoptium)
   ```bash
   # Download from: https://adoptium.net/
   # Install to: C:\Program Files\Eclipse Adoptium\
   ```

2. **Hadoop Winutils** (Windows only)
   ```bash
   # Download hadoop-3.3.x winutils
   # Extract to: C:\hadoop\
   ```

3. **MinIO Server** (Optional - for S3 simulation)
   ```bash
   # Download from: https://min.io/download
   # Run: minio.exe server C:\minio-data
   # Access: http://localhost:9000
   # Credentials: minioadmin / minioadmin
   ```

### Python Environment

```bash
# Clone the repository
git clone https://github.com/shravyaas781-dev/DataLake.git
cd DataLake

# Create virtual environment
python -m venv venv
venv\Scripts\activate  # Windows
source venv/bin/activate  # Linux/Mac

# Install dependencies
pip install -r requirements.txt
```

### Dataset Setup

1. Download **NIH Chest X-ray Dataset** from Kaggle
2. Extract to: `C:\Users\<username>\Downloads\archive (7)\chest_xray\train\`
3. Update paths in scripts if needed

---

## 📊 Pipeline Execution

### Step 1: Bronze Layer Ingestion
```bash
python 01_bronze_ingestion.py
```
**Output**: 5,216 records ingested, partitioned by diagnosis label

### Step 2: Silver Layer Optimization
```bash
python 02_silver_optimizer.py
# OR
python 02_save_ml_model.py  # Standalone ML training
```
**Output**: 
- 261 anomalies detected and removed
- HIPAA-compliant patient ID hashing
- ML model saved to `data/models/`

### Step 3: Gold Layer Analytics
```bash
python 03_gold_consumer.py
```
**Output**: 
- Analytics uploaded to MinIO S3
- Governance lineage logs generated
- Dashboard-ready CSV files

### Step 4: Visualization & Reporting
```bash
# Simple dashboard
python 04_dashboard.py

# Quality report
python 09_quality_report.py

# Performance audit
python 11_final_audit.py

# Interactive Streamlit dashboard
streamlit run 12_streamlit.py
```

### Step 5: ML Model Serving
```bash
python 07_ml_serving_api.py
```
**API Endpoints**:
- `GET /` - Health check
- `GET /predict?image_size_bytes=50000` - Anomaly prediction

Test the API:
```bash
curl "http://127.0.0.1:8000/predict?image_size_bytes=50000"
```

---

## 📈 Performance Metrics

### Storage Optimization
| Metric | Value |
|--------|-------|
| Raw JPEG Dataset | 540 MB |
| Bronze Layer (Parquet) | 0.44 MB |
| Silver Layer (Delta) | 0.14 MB |
| **Compression Ratio** | **68% reduction** |

### Query Performance
| Query Type | Time | Speedup |
|------------|------|---------|
| Bronze (Full Scan) | 0.8s | - |
| Silver (Partitioned) | 0.2s | **4x faster** |

### Data Quality
| Metric | Value |
|--------|-------|
| Total Records Processed | 5,216 |
| Clean Records (Silver) | 4,955 |
| Anomalies Detected | 261 |
| **Anomaly Rate** | **5.0%** |

---

## 🔒 HIPAA Compliance

The pipeline implements healthcare data protection through:

1. **De-identification**: SHA-256 hashing of patient identifiers
2. **Access Control**: Simulated role-based access (MinIO)
3. **Audit Trails**: Complete lineage tracking in JSON logs
4. **Data Masking**: Original file names removed in Silver layer

**Example**:
```python
# Original: patient_12345.jpeg
# Hashed: 5e884898da28047151d0e56f8dc6292773603d0d6aabbdd62a11ef721d1542d8
```

---

## 🤖 Machine Learning

### Anomaly Detection Model

**Algorithm**: Isolation Forest  
**Contamination**: 5%  
**Feature**: Image file size (bytes)

**Training**:
```python
from sklearn.ensemble import IsolationForest
model = IsolationForest(contamination=0.05, random_state=42)
model.fit(df[['length']])
```

**Prediction**:
- `1` = Normal image
- `-1` = Anomaly (corrupted/invalid file)

**Use Cases**:
- Detect corrupted medical images
- Identify unusual file sizes
- Quality control automation

---

## 💰 Cost Optimization

### Hot/Cold Storage Tiering

```python
# Hot Tier: S3 Standard ($0.023/GB/month)
# Cold Tier: S3 Glacier ($0.004/GB/month)

# Files > 0.8 MB → Cold Storage
# Estimated savings: 40-60% on storage costs
```

**Simulation**:
```bash
python 06_cost_optimizer.py
```

---

## 📊 Dashboard Features

### Streamlit Dashboard (`12_streamlit.py`)

- **Live Metrics**: Real-time KPIs (storage, anomalies, records)
- **Pipeline Flow**: Visual medallion architecture
- **Query Benchmark**: Live performance testing
- **Anomaly Analysis**: Distribution charts and flagged records
- **Cost Tiering**: Hot/Cold storage breakdown
- **Data Lineage**: Complete audit trail visualization

**Launch**:
```bash
streamlit run 12_streamlit.py
```

**Access**: http://localhost:8501

---

## 🧪 Testing & Validation

### Data Explorer
```bash
python 08_data_explorer.py
```
Displays:
- Total records in Silver layer
- Sample data preview
- Storage efficiency metrics

### Final Audit
```bash
python 11_final_audit.py
```
Generates:
- Storage optimization report
- Query performance benchmark
- Anomaly detection summary

---

## 🐛 Troubleshooting

### Common Issues

**1. Java Not Found**
```bash
# Set JAVA_HOME manually
set JAVA_HOME=C:\Program Files\Eclipse Adoptium\jdk-11.0.22.7-hotspot
```

**2. Hadoop Winutils Error**
```bash
# Download winutils.exe and hadoop.dll
# Place in: C:\hadoop\bin\
```

**3. MinIO Connection Failed**
```bash
# Start MinIO server
minio.exe server C:\minio-data

# Create bucket via UI: http://localhost:9000
# Bucket name: medical-gold-layer
```

**4. Import Error: `when` not found**
```python
# Add to imports in 01_bronze_ingestion.py
from pyspark.sql.functions import when
```

---

## 📚 Dataset Information

**Source**: NIH Clinical Center Chest X-ray Dataset (CXR14)  
**Size**: 1,100+ images  
**Classes**: NORMAL, PNEUMONIA  
**Format**: JPEG  
**Use Case**: Medical image classification

**Citation**:
```
Wang X, Peng Y, Lu L, et al. ChestX-ray8: Hospital-scale Chest X-ray 
Database and Benchmarks on Weakly-Supervised Classification and 
Localization of Common Thorax Diseases. IEEE CVPR 2017.
```

---

## 🎓 Learning Outcomes

This project demonstrates:

1. **Big Data Engineering**: PySpark, Delta Lake, Parquet optimization
2. **Data Architecture**: Medallion pattern (Bronze-Silver-Gold)
3. **Machine Learning**: Anomaly detection, model serving
4. **Cloud Technologies**: S3-compatible storage (MinIO)
5. **Data Governance**: Lineage tracking, HIPAA compliance
6. **Performance Tuning**: Partition pruning, compression
7. **API Development**: FastAPI microservices
8. **Visualization**: Streamlit, Plotly dashboards

---

## 🤝 Contributing

Contributions are welcome! Please follow these steps:

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/AmazingFeature`)
3. Commit your changes (`git commit -m 'Add AmazingFeature'`)
4. Push to the branch (`git push origin feature/AmazingFeature`)
5. Open a Pull Request

---

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

---

## 👥 Authors

- **Shravya** - [shravyaas781-dev](https://github.com/shravyaas781-dev)

---

## 🙏 Acknowledgments

- NIH Clinical Center for the CXR14 dataset
- Apache Spark community
- Delta Lake project
- MinIO team
- Streamlit developers

---

## 📞 Contact

For questions or support:
- GitHub Issues: [Create an issue](https://github.com/shravyaas781-dev/DataLake/issues)
- Email: [Your email]

---

## 🔮 Future Enhancements

- [ ] Implement Apache Airflow for pipeline orchestration
- [ ] Add Apache Atlas for enterprise data governance
- [ ] Integrate MLflow for ML experiment tracking
- [ ] Deploy to AWS/Azure cloud infrastructure
- [ ] Add real-time streaming with Kafka
- [ ] Implement advanced ML models (CNN for image classification)
- [ ] Add user authentication and RBAC
- [ ] Create Docker containerization
- [ ] Add CI/CD pipeline with GitHub Actions

---

**⭐ If you find this project useful, please consider giving it a star!**
