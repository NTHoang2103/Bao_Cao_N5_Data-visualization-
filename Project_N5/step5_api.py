"""
BƯỚC 5 – REST API (FastAPI) – Phiên bản hoàn thiện
"""

from fastapi import FastAPI, Query, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import joblib
import pandas as pd
import json
from pathlib import Path
from datetime import datetime, timezone
from typing import List, Dict

app = FastAPI(
    title="Hệ thống Dự báo PM2.5 Thời gian Thực - CMT8",
    description="Dự báo PM2.5 realtime tại trạm CMT8, TP.HCM",
    version="2.0"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Load model khi khởi động
MODEL = None
SCALER = None
FEATURE_NAMES = None

@app.on_event("startup")
def load_model_on_startup():
    global MODEL, SCALER, FEATURE_NAMES
    try:
        MODEL = joblib.load("models/model.pkl")
        SCALER = joblib.load("models/scaler.pkl")
        FEATURE_NAMES = joblib.load("models/feature_names.pkl")
        print("✅ Model loaded successfully!")
    except Exception as e:
        print(f"⚠️ Không tải được model: {e}")

class PredictionInput(BaseModel):
    pm25_lag1: float
    pm25_lag2: float
    pm25_lag3: float
    pm25_roll3: float
    pm25_roll6: float
    pm1: float
    um003: float
    temperature: float
    relativehumidity: float
    hour: int

@app.get("/")
def root():
    return {"message": "PM2.5 Forecasting API đang chạy", "docs": "/docs"}

@app.post("/predict")
def predict_post(data: PredictionInput):
    if MODEL is None:
        raise HTTPException(503, detail="Model chưa được tải")
    
    input_df = pd.DataFrame([data.dict()])
    X = input_df[FEATURE_NAMES]
    pred = float(MODEL.predict(SCALER.transform(X))[0])
    
    level, advice = get_aqi_info(pred)   # hàm từ file trước
    
    return {
        "pm25_predicted": round(pred, 2),
        "aqi_level": level,
        "advice": advice,
        "timestamp": datetime.now(timezone.utc).isoformat()
    }

@app.get("/latest")
def get_latest(n: int = Query(10, ge=1, le=100)):
    p = Path("streaming/predictions.jsonl")
    if not p.exists():
        return {"message": "Chưa có dữ liệu dự báo"}
    
    lines = p.read_text(encoding="utf-8").strip().split("\n")
    results = [json.loads(line) for line in lines[-n:] if line.strip()]
    return {"count": len(results), "predictions": results}

@app.get("/aqi")
def get_current_aqi():
    p = Path("streaming/predictions.jsonl")
    if not p.exists() or p.stat().st_size == 0:
        return {"status": "no_data"}
    
    lines = p.read_text(encoding="utf-8").strip().split("\n")
    latest = json.loads(lines[-1])
    return {
        "timestamp": latest["timestamp"],
        "pm25_actual": latest["pm25_actual"],
        "pm25_predicted": latest["pm25_predicted"],
        "aqi_level": latest["aqi_level"],
        "advice": latest["advice"]
    }

# Hàm hỗ trợ AQI (copy từ consumer)
def get_aqi_info(pm25: float):
    table = [
        (0, 12.0, "TỐT", "Hoạt động ngoài trời bình thường"),
        (12.0, 35.4, "TRUNG BÌNH", "Nhóm nhạy cảm nên hạn chế"),
        (35.4, 55.4, "KÉM", "Người già, trẻ em ở trong nhà"),
        (55.4, 150.4, "XẤU", "Hạn chế hoạt động ngoài trời"),
        (150.4, 9999, "NGUY HIỂM", "Tránh ra ngoài hoàn toàn")
    ]
    for low, high, level, advice in table:
        if low <= pm25 < high:
            return level, advice
    return "N/A", ""

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)