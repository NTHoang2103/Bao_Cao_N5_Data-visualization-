"""
run_all.py 
===================================================================
"""
import os
import sys
import time
import json
import argparse
from pathlib import Path
# Thêm đường dẫn để import các module
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

def banner(title: str):
    print("\n" + "=" * 70)
    print(f"  {title}")
    print("=" * 70)

def check_directories():
    """Tạo các thư mục cần thiết"""
    dirs = ["data", "models", "streaming"]
    for d in dirs:
        Path(d).mkdir(exist_ok=True)
    print(" Đã kiểm tra và tạo thư mục thành công.")

def run_step1():
    banner("BƯỚC 1/5 – Feature Engineering (No Data Leakage)")
    from step1_features import build_features
    df, feature_cols = build_features(test_size=0.2)
    df.to_csv("data/features.csv", index=False)
    print(f"   Số mẫu sau xử lý: {len(df):,}")
    print(f"   Đã lưu: data/features.csv")

def run_step2():
    banner("BƯỚC 2/5 – Huấn luyện mô hình")
    from step2_train import train
    model, scaler, metrics = train()
    print(f"   MAE  : {metrics['MAE']:.3f} µg/m³")
    print(f"   RMSE : {metrics['RMSE']:.3f} µg/m³")
    print(f"   R²   : {metrics['R2']:.4f}")

def run_step3():
    banner("BƯỚC 3/5 – Producer (Giả lập stream)")
    from step3_producer import run as producer_run
    producer_run(max_messages=250, verbose=True)

def run_step4():
    banner("BƯỚC 4/5 – Consumer & Realtime Prediction")
    from step4_consumer import run_sim
    run_sim(max_preds=250, verbose=True)

def run_step5():
    banner("BƯỚC 5/5 – Khởi động FastAPI Server")
    print("   API sẽ chạy tại: http://localhost:8000")
    print("   Swagger UI     : http://localhost:8000/docs")
    print("   AQI hiện tại   : http://localhost:8000/aqi")
    print("   Latest predictions: http://localhost:8000/latest?n=10")
    print("\n   Nhấn Ctrl + C để dừng server.")
    print("   (Bạn có thể chạy riêng: uvicorn step5_api:app --reload --port 8000)")

def run_summary():
    banner("TỔNG KẾT HỆ THỐNG DỰ BÁO PM2.5 THỜI GIAN THỰC")    
    # Đọc metrics
    try:
        with open("models/metrics.json", encoding="utf-8") as f:
            metrics = json.load(f)
        print(f"   Mô hình           : LightGBM / Gradient Boosting")
        print(f"   MAE               : {metrics.get('MAE', 'N/A')} µg/m³")
        print(f"   RMSE              : {metrics.get('RMSE', 'N/A')} µg/m³")
        print(f"   R²                : {metrics.get('R2', 'N/A')}")
    except:
        print("   Không tìm thấy metrics.json")
    # Đọc kết quả streaming
    pred_path = Path("streaming/predictions.jsonl")
    if pred_path.exists():
        lines = [json.loads(line) for line in pred_path.read_text(encoding="utf-8").strip().split("\n") if line.strip()]
        if lines:
            errors = [x["error_abs"] for x in lines]
            preds = [x["pm25_predicted"] for x in lines]
            aqi_count = {}
            for x in lines:
                lvl = x.get("aqi_level", "N/A")
                aqi_count[lvl] = aqi_count.get(lvl, 0) + 1
            print(f"\n   Streaming Results ({len(lines)} dự báo)")
            print(f"   MAE realtime      : {np.mean(errors):.3f} µg/m³")
            print(f"   PM2.5 trung bình  : {np.mean(preds):.2f} µg/m³")
            print(f"   Phân bố AQI:")
            for lvl, cnt in sorted(aqi_count.items(), key=lambda x: -x[1]):
                print(f"      {lvl:<15} : {cnt} lần")    
    print("\n" + "="*70)
    print("   Các file chính đã tạo:")
    files = [
        "data/features.csv",
        "models/model.pkl",
        "models/scaler.pkl",
        "models/metrics.json",
        "streaming/buffer.jsonl",
        "streaming/predictions.jsonl"
    ]
    for f in files:
        status = "Tồn tại" if Path(f).exists() else "Chưa có"
        print(f"      {status}  →  {f}")    
    print("\n Để khởi động API:")
    print(f"""
     Khởi động API:
     uvicorn step5_api:app --reload --port 8000
    Swagger: http://localhost:8000/docs
    AQI now: http://localhost:8000/aqi
    Latest : http://localhost:8000/latest?n=10

""")

def main():
    parser = argparse.ArgumentParser(description="PM2.5 Realtime Forecasting Pipeline")
    parser.add_argument("--step", type=int, choices=[1,2,3,4,5], help="Chạy riêng một bước")
    parser.add_argument("--all", action="store_true", help="Chạy toàn bộ pipeline")
    args = parser.parse_args()
    start_time = time.time()
    check_directories()
    try:
        if args.step == 1:
            run_step1()
        elif args.step == 2:
            run_step2()
        elif args.step == 3:
            run_step3()
        elif args.step == 4:
            run_step4()
        elif args.step == 5:
            run_step5()
        else:
            # Chạy full pipeline
            print(" BẮT ĐẦU TOÀN BỘ PIPELINE\n")
            run_step1()
            run_step2()
            run_step3()
            run_step4()
            run_summary()            
            total_time = time.time() - start_time
            print(f"\n Hoàn thành toàn bộ pipeline trong {total_time:.1f} giây!")
    except Exception as e:
        print(f"\n Lỗi: {e}")
        print("   Vui lòng kiểm tra các file và chạy lại từng bước.")

if __name__ == "__main__":
    # Cần import numpy cho summary
    import numpy as np
    main()