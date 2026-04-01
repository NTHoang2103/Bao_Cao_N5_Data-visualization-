"""
BƯỚC 3 – Kafka Producer (giả lập)
=====================================
Mô phỏng luồng:
  OpenAQ API  →  Kafka Producer  →  Topic "pm25_raw"
Chế độ:
  SIM  (mặc định) – đọc dữ liệu lịch sử, ghi ra streaming/buffer.jsonl
  REAL            – gọi OpenAQ API thật + đẩy vào Kafka broker thật

Để chuyển sang REAL:
  1. Đặt USE_REAL_KAFKA = True
  2. Điền OPENAQ_API_KEY (đăng ký miễn phí tại explore.openaq.org)
  3. Chạy Kafka broker: docker compose up -d kafka
"""
import json
import time
import os
import requests
import pandas as pd
from datetime import datetime, timezone
# ── CONFIG ────────────────────────────────────────────────────
LOCATION_ID    = 3276359          # CMT8 – TPHCM
OPENAQ_API_KEY = ""               # để trống → dùng SIM mode
KAFKA_TOPIC    = "pm25_raw"
KAFKA_BROKER   = "localhost:9092"
BUFFER_PATH    = "streaming/buffer.jsonl"
INTERVAL_SEC   = 0.2              # giây giữa 2 message (SIM)
USE_REAL_KAFKA = False
# ── Kafka setup (chỉ import khi cần) ─────────────────────────
def get_kafka_producer():
    from kafka import KafkaProducer
    return KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
# ── OpenAQ API v3 ─────────────────────────────────────────────
def fetch_openaq(location_id: int) -> list[dict]:
    """Gọi OpenAQ API lấy measurement mới nhất cho 1 location."""
    url = f"https://api.openaq.org/v3/locations/{location_id}/latest"
    headers = {"X-API-Key": OPENAQ_API_KEY} if OPENAQ_API_KEY else {}
    try:
        r = requests.get(url, headers=headers, timeout=10)
        r.raise_for_status()
        rows = []
        for item in r.json().get("results", []):
            rows.append({
                "datetimeUtc"     : item.get("datetime", {}).get("utc", ""),
                "parameter"       : item.get("parameter", {}).get("name", ""),
                "value"           : item.get("value"),
            })
        return rows
    except Exception as e:
        print(f"  ⚠ OpenAQ API lỗi: {e}")
        return []

def openaq_to_record(api_rows: list[dict]) -> dict | None:
    """Gom nhiều parameter từ 1 lần gọi API thành 1 record dict."""
    params = {r["parameter"]: r["value"] for r in api_rows if r["value"] is not None}
    needed = {"pm25", "pm1", "temperature", "relativehumidity", "um003"}
    if not needed.issubset(params.keys()):
        return None
    ts = api_rows[0]["datetimeUtc"] if api_rows else datetime.now(timezone.utc).isoformat()
    return {
        "datetimeUtc"     : ts,
        "pm25"            : params["pm25"],
        "pm1"             : params["pm1"],
        "um003"           : params.get("um003", 0),
        "temperature"     : params["temperature"],
        "relativehumidity": params["relativehumidity"],
        "source"          : "openaq_api",
    }
# ── Giả lập từ data lịch sử ───────────────────────────────────
def sim_records(csv_path: str = "data/features.csv"):
    """Yield từng record từ CSV lịch sử như stream realtime."""
    df = pd.read_csv(csv_path)
    for _, row in df.iterrows():
        yield {
            "datetimeUtc"     : str(row["datetimeUtc"]),
            "pm25"            : float(row["pm25"]),
            "pm1"             : float(row["pm1"]),
            "um003"           : float(row["um003"]),
            "temperature"     : float(row["temperature"]),
            "relativehumidity": float(row["relativehumidity"]),
            "source"          : "history_replay",
        }
# ── Gửi message ───────────────────────────────────────────────
def send(record: dict, producer=None):
    msg = json.dumps(record)
    if USE_REAL_KAFKA and producer:
        producer.send(KAFKA_TOPIC, value=record)
        producer.flush()
    else:
        with open(BUFFER_PATH, "a") as f:
            f.write(msg + "\n")
# ── Main ──────────────────────────────────────────────────────
def run(max_messages: int = 200, verbose: bool = True):
    os.makedirs("streaming", exist_ok=True)
    # Xoá buffer cũ
    if os.path.exists(BUFFER_PATH):
        os.remove(BUFFER_PATH)
    producer = get_kafka_producer() if USE_REAL_KAFKA else None
    mode = "REAL Kafka + OpenAQ API" if USE_REAL_KAFKA else "SIM (file buffer)"
    if verbose:
        print(f"\n{'='*55}")
        print(f"  BƯỚC 3 – Kafka Producer")
        print(f"{'='*55}")
        print(f"  Mode     : {mode}")
        print(f"  Topic    : {KAFKA_TOPIC}")
        print(f"  Messages : {max_messages}")
        print()
    count = 0

    for record in sim_records():
        send(record, producer)
        count += 1
        if verbose and count % 50 == 0:
            print(f" Đã gửi {count} messages "
                  f"(pm25={record['pm25']:.1f})")
        if count >= max_messages:
            break
        time.sleep(INTERVAL_SEC)

    if verbose:
        print(f"\n Producer gửi xong {count} messages -> {BUFFER_PATH}")

if __name__ == "__main__":
    run(max_messages=200)
