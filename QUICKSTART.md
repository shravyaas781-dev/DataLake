# Quick Start Guide

Get the Healthcare Data Lake up and running in minutes!

## 🚀 Fast Track Setup

### 1. Install Dependencies (2 minutes)
```bash
pip install -r requirements.txt
```

### 2. Verify Prerequisites
- ✅ Java 11 installed at `C:\Program Files\Eclipse Adoptium\jdk*`
- ✅ Hadoop binaries at `C:\hadoop`
- ✅ Medical images at `C:\Users\<username>\Downloads\archive (7)\chest_xray\train\`

### 3. Run Complete Pipeline (30 minutes)
```bash
# Bronze Layer - Data Ingestion (5-10 min)
python 01_bronze_ingestion.py

# Silver Layer - Cleaning & ML (10-15 min)
python 02_silver_optimizer.py

# Gold Layer - Analytics (2-3 min)
python 03_gold_consumer.py
```

### 4. Run Query Optimization (20 minutes)
```bash
# Optimize queries (15-20 min)
python query_optimizer_simple.py

# Generate visualizations (1-2 min)
python data_lake_visualizer.py

# Launch dashboard
streamlit run optimizer_dashboard.py
```

## 📊 What You'll See

### After Bronze Layer:
```
✓ data/bronze_layer/ created
✓ ~5,000 medical records ingested
✓ Metadata extracted from images
```

### After Silver Layer:
```
✓ data/silver_layer/ created
✓ HIPAA masking applied
✓ Anomaly detection model trained
✓ ~5% anomalous records filtered
```

### After Gold Layer:
```
✓ data/gold_layer/ created
✓ Analytics reports generated
✓ Governance logs created
```

### After Query Optimization:
```
✓ 2-5x query speedup achieved
✓ 4 interactive visualizations created
✓ Dashboard available at http://localhost:8501
```

## 🎯 Key Metrics to Expect

| Metric | Value |
|--------|-------|
| Storage Savings | 99.96% |
| Query Speedup | 2-5x |
| Anomaly Detection | ~5% |
| Processing Time | ~30 min total |

## 🔧 Quick Troubleshooting

### "Java not found"
```bash
# Check Java installation
java -version

# If not found, download from:
# https://adoptium.net/
```

### "Path does not exist"
Update the data path in `01_bronze_ingestion.py`:
```python
raw_data_path = r"C:\Users\YOUR_USERNAME\Downloads\archive (7)\chest_xray\train\*\*"
```

### "Module not found"
```bash
pip install -r requirements.txt
```

## 📚 Next Steps

1. **Explore the Dashboard**: Open http://localhost:8501
2. **Check Visualizations**: Open HTML files in `data/optimization/visualizations/`
3. **Run ML API**: `python 07_ml_serving_api.py`
4. **Read Full Guide**: See `EXECUTION_GUIDE.md` for details

## 🎓 Demo Mode

For a quick demo without full data:
```bash
# Use sample data (if available)
python 08_data_explorer.py  # Explore existing data
python 04_dashboard.py      # Generate quick charts
```

## 💡 Pro Tips

1. **Run in order**: Bronze → Silver → Gold → Optimization
2. **Check logs**: Each script prints progress and results
3. **Save results**: All outputs are saved in `data/` folder
4. **Rerun anytime**: Scripts are idempotent (safe to rerun)

## 🆘 Need Help?

- Check `EXECUTION_GUIDE.md` for detailed instructions
- Review `README.md` for architecture details
- Verify all prerequisites are installed
- Ensure data paths match your system

---

**Ready to start?** Run the first command and watch the magic happen! ✨
