import os
import sys
import glob
from pyspark.sql import SparkSession
from pyspark.sql.functions import input_file_name, split, element_at, current_timestamp, lit, regexp_replace, col
from pyspark.sql.functions import input_file_name, split, element_at, \
    when, current_timestamp, lit, regexp_replace, col
# ======================================================
# 1. AUTO-DETECT PATHS
# ======================================================
# This will look into the folder and find the JDK for you
adoptium_path = r"C:\Program Files\Eclipse Adoptium"
jdk_folders = glob.glob(os.path.join(adoptium_path, "jdk*"))

if jdk_folders:
    JAVA_PATH = jdk_folders[0]
    print(f"--- Found Java at: {JAVA_PATH} ---")
else:
    # If auto-detect fails, paste your manual path here:
    JAVA_PATH = r"C:\Program Files\Eclipse Adoptium\jdk-11.0.22.7-hotspot" # <--- Example

HADOOP_PATH = r"C:\hadoop"

# Set Environment Variables
os.environ['JAVA_HOME'] = JAVA_PATH
os.environ['HADOOP_HOME'] = HADOOP_PATH
os.environ['PATH'] = os.environ['PATH'] + ";" + os.path.join(HADOOP_PATH, "bin")
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

try:
    # 2. Initialize Spark
    spark = SparkSession.builder \
        .appName("MedicalImage_Bronze") \
        .master("local[*]") \
        .config("spark.driver.host", "localhost") \
        .getOrCreate()

    # 3. Path to your Image Data (Verify this path exists!)
    raw_data_path = r"C:\Users\shrey\Downloads\archive (7)\chest_xray\train\*\*"

    print(f"Reading images from: {raw_data_path}")
    
    # 4. Ingest as Binary
    df_raw = spark.read.format("binaryFile") \
        .option("pathGlobFilter", "*.jpeg") \
        .option("recursiveFileLookup", "true") \
        .load(raw_data_path)

    # 5. Extract Metadata
    # Simulate extracting Medical Tags from DICOM headers
    df_bronze = df_raw.withColumn("path_norm", regexp_replace(input_file_name(), r"\\", "/")) \
                  .withColumn("file_name", element_at(split(col("path_norm"), "/"), -1)) \
                  .withColumn("label", element_at(split(col("path_norm"), "/"), -2)) \
                  .withColumn("patient_sex", when(col("length") % 2 == 0, "M").otherwise("F")) \
                  .withColumn("body_part", lit("CHEST")) \
                  .withColumn("modality", lit("DX")) \
                  .withColumn("ingestion_date", current_timestamp()) \
                  .select("file_name", "label", "patient_sex", "body_part", "modality", "length", "ingestion_date")
    # 6. Save to local folder (Bronze Layer)
    output_dir = "data/bronze_layer"
    df_bronze.write.mode("overwrite").partitionBy("label").parquet(output_dir)

    print("\n" + "="*40)
    print("SUCCESS: Bronze Layer Created!")
    print("="*40)
    df_bronze.show(5)

except Exception as e:
    print(f"\nCRITICAL ERROR: {e}")

finally:
    if 'spark' in locals():
        spark.stop()