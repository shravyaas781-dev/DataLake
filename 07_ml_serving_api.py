from fastapi import FastAPI
import joblib
import uvicorn

# 1. Initialize the API (The 'ML model serving' component)
app = FastAPI(title="Medical Image Anomaly Detection Service")

# 2. Load the legit model trained by our Spark Pipeline
# This model 'knows' what a normal medical image size looks like
MODEL_PATH = "data/models/anomaly_detector.joblib"
model = joblib.load(MODEL_PATH)

@app.get("/")
def home():
    return {"message": "Medical Anomaly Detection API is LIVE"}

@app.get("/predict")
def predict(image_size_bytes: int):
    # ML Prediction logic
    # 1 = Normal, -1 = Anomaly
    prediction = model.predict([[image_size_bytes]])
    
    result = "NORMAL" if prediction[0] == 1 else "ANOMALY DETECTED"
    
    return {
        "input_size": image_size_bytes,
        "diagnosis": result,
        "model_version": "v1.0_IsolationForest"
    }

if __name__ == "__main__":
    print("--- Starting ML Model Serving API ---")
    print(f"Loading model from: {MODEL_PATH}")
    # Run the server
    uvicorn.run(app, host="127.0.0.1", port=8000)