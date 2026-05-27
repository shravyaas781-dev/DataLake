import os
import sys
import glob
import json
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, avg, round, current_date

# ======================================================
# 1. ENTERPRISE BDT CONFIGURATION
# ======================================================
# Windows Path Fixes
adoptium_path = r"C:\Program Files\Eclipse Adoptium"
jdk_folders = glob.glob(os.path.join(adoptium_path, "jdk*"))
os.environ['JAVA_HOME'] = jdk_folders[0] if jdk_folders else ""
os.environ['HADOOP_HOME'] = r'C:\hadoop'
os.environ['PATH'] = os.environ['PATH'] + ";" + r"C:\hadoop\bin"
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

# 2. Initialize Spark Session (local only, no S3 jars needed)
spark = SparkSession.builder \
    .appName("Medical_Gold_Consumption") \
    .master("local[*]") \
    .config("spark.driver.host", "localhost") \
    .getOrCreate()

print("\n" + "="*60)
print("PHASE 3: CONSUMPTION ZONE (GOLD LAYER - S3 & ANALYTICS)")
print("="*60)

try:
    # 3. LOAD CURATED SILVER DATA
    silver_path = "data/silver_layer"
    print(f"Loading Curated Data from Silver Layer: {silver_path}")
    df_silver = spark.read.parquet(silver_path)
    print(f"Silver records loaded: {df_silver.count()}")

    # 4. SPARK SQL QUERIES
    df_silver.createOrReplaceTempView("medical_records")

    print("Executing Clinical Analytics SQL...")
    gold_analytics = spark.sql("""
        SELECT 
            label as diagnosis,
            count(*) as total_patients,
            round(avg(length) / 1024 / 1024, 2) as avg_file_size_mb,
            current_date() as report_date
        FROM medical_records
        GROUP BY label
    """)

    # 5. WRITE LOCAL (S3 skipped - requires MinIO running with 'medical-gold-layer' bucket)
    local_path = "data/gold_layer"
    print(f"Writing Gold Report locally: {local_path}")
    gold_analytics.coalesce(1).write.mode("overwrite").csv(local_path, header=True)
    print("Local gold layer written successfully.")

    # Uncomment below once MinIO is running and bucket is created:
    # s3_path = "s3a://medical-gold-layer/analytics_report"
    # gold_analytics.write.mode("overwrite").csv(s3_path, header=True)

    # 6. MONITORING & GOVERNANCE
    atlas_lineage = {
        "entity": "Gold_Analytics_Process",
        "input": silver_path,
        "output": local_path,
        "compliance": "HIPAA_MASKED",
        "timestamp": time.ctime(),
        "status": "SUCCESS"
    }
    with open("data/lineage_governance_report.json", "w") as f:
        json.dump(atlas_lineage, f, indent=4)
    print("Governance Lineage Log generated.")

    print("\n" + "="*40)
    print("GOLD LAYER COMPLETE")
    print("="*40)
    gold_analytics.show()

except Exception as e:
    print(f"\nCRITICAL ERROR: {e}")

finally:
    spark.stop()