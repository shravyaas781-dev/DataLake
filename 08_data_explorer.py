import os
import sys
from pyspark.sql import SparkSession

# Standard Windows Setup
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

spark = SparkSession.builder.appName("Explorer").master("local[*]").getOrCreate()

print("\n" + "="*60)
print("EXPLORING THE CURATED SILVER LAYER (The Real Big Data Output)")
print("="*60)

# Load the Silver Layer (The 'Legit' cleaned records)
df_silver = spark.read.parquet("data/silver_layer")

# 1. Show the sheer volume of records
total = df_silver.count()
print(f"Total High-Quality Medical Records Processed: {total}")

# 2. Show the 'Audit Trail' (Metadata extraction from the JPEGs)
print("\nSample of the Curated Medical Catalog:")
df_silver.select("file_name", "label", "length", "ingestion_date").show(20, truncate=False)

# 3. Prove the optimization (Storage Optimizer Box)
print("\nStorage Efficiency Check:")
df_silver.selectExpr("avg(length)/1024 as avg_size_kb").show()

spark.stop()