import os
import sys
import glob
from pyspark.sql import SparkSession
from sklearn.ensemble import IsolationForest
import joblib

# --- WINDOWS ENVIRONMENT SETUP (THE FIX) ---
adoptium_path = r"C:\Program Files\Eclipse Adoptium"
jdk_folders = glob.glob(os.path.join(adoptium_path, "jdk*"))
if jdk_folders:
    os.environ['JAVA_HOME'] = jdk_folders[0]
else:
    print("!!! ERROR: Java folder not found. Check your Eclipse Adoptium path.")

os.environ['HADOOP_HOME'] = r'C:\hadoop'
os.environ['PATH'] = os.environ['PATH'] + ";" + r"C:\hadoop\bin"
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

# 1. Initialize Spark
spark = SparkSession.builder \
    .appName("Save_ML_Model") \
    .master("local[*]") \
    .config("spark.driver.host", "localhost") \
    .getOrCreate()

print("\n" + "="*40)
print("PHASE 2 REPAIR: SAVING ML MODEL FOR SERVING")
print("="*40)

try:
    # 2. Create the directory if it doesn't exist
    if not os.path.exists("data/models"):
        os.makedirs("data/models")
        print("Created directory: data/models")

    # 3. Load the data you already ingested
    print("Loading Bronze Layer...")
    df = spark.read.parquet("data/bronze_layer")

    # 4. Train the Isolation Forest (Matches 'ML anomaly detect' in diagram)
    print("Training Isolation Forest Anomaly Detector...")
    pdf = df.select("length").toPandas()
    model = IsolationForest(contamination=0.05, random_state=42)
    model.fit(pdf[['length']])

    # 5. Save the model legitimately
    model_path = "data/models/anomaly_detector.joblib"
    joblib.dump(model, model_path)

    print(f"\nSUCCESS: Model saved at {os.path.abspath(model_path)}")
    print("Now you can run the ML Serving API!")

except Exception as e:
    print(f"\nCRITICAL ERROR: {e}")

finally:
    spark.stop()