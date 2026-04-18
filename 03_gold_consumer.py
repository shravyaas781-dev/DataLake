import os
import sys
import glob
import json
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, avg, round, current_date

# ======================================================
# 1. ENTERPRISE BDT CONFIGURATION (LEGIT S3 & HDFS)
# ======================================================
# This line tells Spark to download the real AWS S3 connectors from Maven
os.environ['PYSPARK_SUBMIT_ARGS'] = '--packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 pyspark-shell'

# Windows Path Fixes
adoptium_path = r"C:\Program Files\Eclipse Adoptium"
jdk_folders = glob.glob(os.path.join(adoptium_path, "jdk*"))
os.environ['JAVA_HOME'] = jdk_folders[0] if jdk_folders else ""
os.environ['HADOOP_HOME'] = r'C:\hadoop'
os.environ['PATH'] = os.environ['PATH'] + ";" + r"C:\hadoop\bin"
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

# 2. Initialize "Legit" Spark Session with S3A Support
spark = SparkSession.builder \
    .appName("Medical_Gold_Consumption") \
    .master("local[*]") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.driver.host", "localhost") \
    .getOrCreate()

print("\n" + "="*60)
print("PHASE 3: CONSUMPTION ZONE (GOLD LAYER - S3 & ANALYTICS)")
print("="*60)

try:
    # 3. LOAD CURATED SILVER DATA
    print("Loading Curated Data from Silver Layer...")
    df_silver = spark.read.parquet("data/silver_layer")

    # 4. SPARK SQL QUERIES (Matching "Spark SQL queries" in Gold box)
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

    # 5. WRITE TO AWS S3 (Matching "AWS S3 / GCS" in Gold box)
    # Note: Make sure you created 'medical-gold-layer' bucket in MinIO
    s3_path = "s3a://medical-gold-layer/analytics_report"
    print(f"Uploading Gold Report to S3: {s3_path}")
    gold_analytics.write.mode("overwrite").csv(s3_path, header=True)

    # 6. LOCAL BACKUP FOR DASHBOARD (Matches "dashboard / reporting" box)
    # We save a local copy so your 04_dashboard.py script can still find it easily
    gold_analytics.coalesce(1).write.mode("overwrite").csv("data/gold_layer", header=True)

    # 7. MONITORING & GOVERNANCE (Matching "Apache Atlas / Data Lineage" box)
    atlas_lineage = {
        "entity": "Gold_Analytics_Process",
        "input": "data/silver_layer (Delta/Parquet)",
        "output": s3_path,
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
    print("\nTip: Ensure MinIO is running and 'medical-gold-layer' bucket exists.")

finally:
    spark.stop()