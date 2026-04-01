"""
BƯỚC 4 – Kafka Consumer + Streaming Predictor
================================================
Đọc từ Kafka topic "pm25_raw"  (hoặc buffer.jsonl trong SIM mode)
→ Giữ sliding window 6 điểm gần nhất
→ Xây dựng 10 đặc trưng realtime
→ Scale + Predict
→ Ghi kết quả ra streaming/predictions.jsonl + console

Đây là trái tim của hệ thống streaming theo gợi ý thầy:
  API → Kafka → Streaming → 10 features → Model → Kết quả
"""
import json
import time
import os
import pickle
import numpy as np
import pandas as pd
from collections import deque
from datetime import datetime, timezone
KAFKA_TOPIC    = "pm25_raw"
KAFKA_BROKER   = "localhost:9092"
BUFFER_PATH    = "streaming/buffer.jsonl"
PRED_PATH      = "streaming/predictions.jsonl"
USE_REAL_KAFKA = False
# ── Ngưỡng AQI (theo WHO 2021 + QCVN 05:2023) ────────────────
AQI_TABLE = [
    (0,    12.0,  " TỐT",        "Có thể hoạt động bình thường ngoài trời"),
    (12,   35.4,  " TRUNG BÌNH", "Nhóm nhạy cảm hạn chế ra ngoài"),
    (35.4, 55.4,  " KÉM",        "Người già, trẻ em nên ở trong nhà"),
    (55.4, 150.4, " XẤU",        "Mọi người hạn chế hoạt động ngoài trời"),
    (150,  9999,  " NGUY HIỂM",  "Tránh toàn bộ hoạt động ngoài trời"),
]

def aqi_level(pm25: float) -> tuple[str, str]:
    for lo, hi, label, advice in AQI_TABLE:
        if lo <= pm25 < hi:
            return label, advice
    return "N/A", ""
# ── Load model ────────────────────────────────────────────────
def load_model():
    with open("models/model.pkl",         "rb") as f: model    = pickle.load(f)
    with open("models/scaler.pkl",        "rb") as f: scaler   = pickle.load(f)
    with open("models/feature_names.pkl", "rb") as f: features = pickle.load(f)
    return model, scaler, features
# ── Sliding window feature builder ────────────────────────────
class WindowFeatureBuilder:
    """
    Giữ deque 6 điểm gần nhất.
    Mỗi khi thêm điểm mới, tính ngay 10 đặc trưng mà
    không cần nhìn vào tương lai (đúng với điều kiện realtime).
    """
    SIZE = 6

    def __init__(self):
        self.buf: deque = deque(maxlen=self.SIZE)

    def push(self, record: dict):
        ts  = record.get("datetimeUtc", "")
        try:
            hour = datetime.fromisoformat(ts.replace("Z", "+00:00")).hour
        except Exception:
            hour = 0
        self.buf.append({
            "pm25"            : float(record["pm25"]),
            "pm1"             : float(record["pm1"]),
            "um003"           : float(record["um003"]),
            "temperature"     : float(record["temperature"]),
            "relativehumidity": float(record["relativehumidity"]),
            "hour"            : hour,
        })
    @property
    def ready(self) -> bool:
        return len(self.buf) >= 4

    def features(self) -> dict | None:
        if not self.ready:
            return None
        b = list(self.buf)
        cur = b[-1]
        vals = [x["pm25"] for x in b]

        def lag(n): return b[-n-1]["pm25"] if len(b) > n else b[0]["pm25"]
        def roll(w): return float(np.mean(vals[-w:])) if len(vals) >= w else float(np.mean(vals))
        return {
            "pm25_lag1"       : lag(1),
            "pm25_lag2"       : lag(2),
            "pm25_lag3"       : lag(3),
            "pm25_roll3"      : roll(3),
            "pm25_roll6"      : roll(6),
            "pm1"             : cur["pm1"],
            "um003"           : cur["um003"],
            "temperature"     : cur["temperature"],
            "relativehumidity": cur["relativehumidity"],
            "hour"            : cur["hour"],
        }
# ── Predict ───────────────────────────────────────────────────
def predict(model, scaler, feat_names: list, feat_dict: dict) -> float:
    X = pd.DataFrame([feat_dict])[feat_names]
    return float(model.predict(scaler.transform(X))[0])
# ── Consumer SIM mode (đọc từ JSONL buffer) ───────────────────
def run_sim(model, scaler, feat_names: list,
            max_preds: int = 9999, verbose: bool = True):
    os.makedirs("streaming", exist_ok=True)
    if os.path.exists(PRED_PATH):
        os.remove(PRED_PATH)

    if verbose:
        print(f"\n{'='*55}")
        print("  BƯỚC 4 – Consumer + Dự báo streaming")
        print(f"{'='*55}")
        print(f"  Đọc từ : {BUFFER_PATH}")
        print(f"  Ghi ra : {PRED_PATH}")
        print()
        print(f"  {'Thời gian':<18} {'Thực tế':>8} {'Dự báo':>8}"
              f" {'Sai số':>7}  AQI")
        print(f"  {'-'*65}")
    builder = WindowFeatureBuilder()
    seen    = 0
    n_pred  = 0
    all_errors = []

    while n_pred < max_preds:
        if not os.path.exists(BUFFER_PATH):
            time.sleep(0.1)
            continue
        with open(BUFFER_PATH) as f:
            lines = f.readlines()

        for line in lines[seen:]:
            seen += 1
            try:
                rec = json.loads(line.strip())
            except Exception:
                continue

            builder.push(rec)
            feats = builder.features()
            if feats is None:
                continue
            pm25_pred   = predict(model, scaler, feat_names, feats)
            pm25_actual = rec["pm25"]
            err         = abs(pm25_pred - pm25_actual)
            level, advice = aqi_level(pm25_pred)
            all_errors.append(err)
            result = {
                "timestamp"     : rec["datetimeUtc"],
                "pm25_actual"   : round(pm25_actual, 2),
                "pm25_predicted": round(pm25_pred, 2),
                "error_abs"     : round(err, 2),
                "aqi_level"     : level,
                "advice"        : advice,
            }
            with open(PRED_PATH, "a") as f:
                f.write(json.dumps(result) + "\n")

            n_pred += 1
            if verbose:
                ts_short = rec["datetimeUtc"][:16].replace("T", " ")
                print(f"  {ts_short:<18} {pm25_actual:>8.2f} {pm25_pred:>8.2f}"
                      f" {err:>7.2f}  {level}")
                if pm25_pred > 55.4:
                    print(f"  {'⚠ CẢNH BÁO: ' + advice}")

        if seen >= len(lines):
            break   # đã xử lý hết buffer
        time.sleep(0.05)

    if verbose and all_errors:
        print(f"\n  {'='*55}")
        print(f"  Tổng dự báo : {n_pred}")
        print(f"  MAE         : {np.mean(all_errors):.3f} µg/m³")
        print(f"  Max Error   : {np.max(all_errors):.3f} µg/m³")
        print(f"  Kết quả  -> {PRED_PATH}")
    return all_errors
# ── Consumer REAL Kafka mode ──────────────────────────────────
def run_real(model, scaler, feat_names: list):
    from kafka import KafkaConsumer
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="earliest",
        group_id="pm25_predictor",
    )
    builder = WindowFeatureBuilder()
    print(f" Kết nối Kafka: {KAFKA_BROKER} | Topic: {KAFKA_TOPIC}")
    for msg in consumer:
        builder.push(msg.value)
        feats = builder.features()
        if feats is None:
            continue
        pm25_pred = predict(model, scaler, feat_names, feats)
        level, _ = aqi_level(pm25_pred)
        print(f"  offset={msg.offset} | pm25_pred={pm25_pred:.2f} | {level}")
# ── Main ──────────────────────────────────────────────────────
if __name__ == "__main__":
    model, scaler, feat_names = load_model()
    if USE_REAL_KAFKA:
        run_real(model, scaler, feat_names)
    else:
        run_sim(model, scaler, feat_names)
