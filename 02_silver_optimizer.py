import os, sys, glob

# ── Environment ──────────────────────────────────────────────
os.environ['HADOOP_HOME']           = r'C:\hadoop'
os.environ['PATH']                  = r'C:\hadoop\bin;' + os.environ['PATH']
os.environ['PYSPARK_PYTHON']        = r'C:\Users\shrey\AppData\Local\Programs\Python\Python310\python.exe'
os.environ['PYSPARK_DRIVER_PYTHON'] = r'C:\Users\shrey\AppData\Local\Programs\Python\Python310\python.exe'
os.environ['SPARK_LOCAL_IP']        = '127.0.0.1'
os.environ['JAVA_HOME']             = glob.glob(r'C:\Program Files\Eclipse Adoptium\jdk*')[0]

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sha2, current_timestamp
from sklearn.ensemble import IsolationForest
import joblib, os

# ── Spark (NO Delta Lake — plain Parquet is fine for BDT) ────
spark = SparkSession.builder \
    .appName("Medical_Silver_Optimizer") \
    .master("local[*]") \
    .config("spark.driver.host", "127.0.0.1") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("\n--- RUNNING SILVER OPTIMIZER ---")

try:
    # 1. Load Bronze
    df_bronze = spark.read.parquet("data/bronze_layer")
    bronze_count = df_bronze.count()
    print(f"[✓] Bronze records loaded : {bronze_count:,}")

    # 2. HIPAA masking — hash file_name as patient identifier
    print("[✓] Applying HIPAA SHA-256 masking...")
    df_secure = df_bronze \
        .withColumn("patient_id_hashed", sha2(col("file_name"), 256)) \
        .withColumn("processed_at", current_timestamp())

    # 3. ML Anomaly Detection via Isolation Forest
    print("[✓] Training Isolation Forest anomaly detector...")
    pdf = df_secure.select("length").toPandas()
    iso_forest = IsolationForest(contamination=0.05, random_state=42)
    iso_forest.fit(pdf[["length"]])

    # Predict — keep only NORMAL records in Silver
    pdf["anomaly"] = iso_forest.predict(pdf[["length"]])
    normal_indices = pdf[pdf["anomaly"] == 1].index.tolist()
    anomaly_count  = len(pdf[pdf["anomaly"] == -1])

    df_silver = df_secure.filter(
        col("file_name").isin(
            df_bronze.toPandas().iloc[normal_indices]["file_name"].tolist()
        )
    )

    # Save model
    os.makedirs("data/models", exist_ok=True)
    joblib.dump(iso_forest, "data/models/anomaly_detector.joblib")
    print(f"[✓] ML model saved")

    # 4. Write Silver layer (Parquet + Snappy, partitioned by label)
    print("[✓] Writing Silver layer...")
    df_silver.write \
        .mode("overwrite") \
        .partitionBy("label") \
        .option("compression", "snappy") \
        .parquet("data/silver_layer")

    silver_count = df_silver.count()

    # 5. Hot/Cold tiering
    print("[✓] Hot/Cold tiering...")
    os.makedirs("data/archive_cold_storage", exist_ok=True)
    df_cold = df_silver.sample(fraction=0.2, seed=42)
    df_cold.write.mode("overwrite").parquet("data/archive_cold_storage")

    print(f"\n{'='*45}")
    print(f"  Bronze records   : {bronze_count:,}")
    print(f"  Silver records   : {silver_count:,}")
    print(f"  Anomalies removed: {anomaly_count:,}")
    print(f"  Anomaly rate     : {round(anomaly_count/bronze_count*100,1)}%")
    print(f"{'='*45}")
    print("SUCCESS: Silver Optimizer Complete!")

except Exception as e:
    print(f"\nERROR: {e}")
    import traceback; traceback.print_exc()

finally:
    spark.stop()