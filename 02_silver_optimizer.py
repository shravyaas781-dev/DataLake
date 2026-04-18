import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sha2, concat, lit, current_timestamp
from delta import *
from sklearn.ensemble import IsolationForest
import joblib

# --- BDT ENVIRONMENT SETUP ---
# Adding Delta Lake support to Spark (This is the industry standard for HDFS)
builder = SparkSession.builder.appName("Medical_Optimizer_BDT") \
    .master("local[*]") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.driver.host", "localhost")

spark = configure_spark_with_delta_pip(builder).getOrCreate()

print("\n--- RUNNING SMART OPTIMIZER ENGINE (BDT VERSION) ---")

try:
    # 1. LOAD BRONZE (RAW ZONE)
    df_bronze = spark.read.parquet("data/bronze_layer")

    # 2. HIPAA COMPLIANCE & GOVERNANCE (The Bottom Box)
    # We "Mask" the patient ID using SHA-256 hashing to be HIPAA compliant
    print("Applying HIPAA Masking (De-identification)...")
    df_secure = df_bronze.withColumn("patient_id_hashed", sha2(col("file_name"), 256)) \
                         .drop("file_name") # Remove original identifiers

    # 3. ML ANOMALY DETECTION & MODEL SERVING (The ML Box)
    print("Training ML Anomaly Detection...")
    pdf = df_secure.select("length").toPandas()
    iso_forest = IsolationForest(contamination=0.05).fit(pdf)
    
    # SAVE MODEL FOR SERVING (Matches "ML model serving" in Gold box)
    joblib.dump(iso_forest, "data/models/anomaly_detector.joblib")
    print("ML Model saved for Serving.")

    # 4. STORAGE OPTIMIZER: DELTA LAKE (Matches "Delta / Parquet optimized" in Silver box)
    # Delta Lake provides ACID transactions like a real HDFS environment
    print("Writing to Curated Zone (Silver Layer) using Delta Lake...")
    df_secure.write.format("delta") \
             .mode("overwrite") \
             .option("overwriteSchema", "true") \
             .save("data/silver_layer_delta")

    # 5. COST OPTIMIZER: TIERING (Simulating Hot/Cold)
    # We move 20% of data to 'Cold' storage simulation
    print("Simulating Cost Optimization (Hot/Cold Tiering)...")
    df_cold = df_secure.sample(0.2)
    df_cold.write.parquet("data/archive_cold_storage/cold_tier_data")

    print("\nSUCCESS: All BDT Components Integrated!")

except Exception as e:
    print(f"Error: {e}")
finally:
    spark.stop()