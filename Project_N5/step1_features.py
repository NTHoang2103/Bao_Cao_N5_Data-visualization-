"""
BƯỚC 1 – Feature Engineering
==============================
Input : data/raw_data.csv  (OpenAQ – trạm CMT8, TPHCM)
Output: data/features.csv

10 đặc trưng được tạo ra:
  Lag           : pm25_lag1, pm25_lag2, pm25_lag3
  Rolling mean  : pm25_roll3, pm25_roll6
  Cảm biến      : pm1, um003, temperature, relativehumidity
  Thời gian     : hour
"""
import pandas as pd
import numpy as np

FEATURE_COLS = [
    "pm25_lag1", "pm25_lag2", "pm25_lag3",
    "pm25_roll3", "pm25_roll6",
    "pm1", "um003", "temperature", "relativehumidity",
    "hour",
]
TARGET = "pm25"

def build_features(csv_path: str = "data/raw_data.csv") -> pd.DataFrame:
    # ── Load & pivot wide ──────────────────────────────────────
    raw = pd.read_csv(csv_path)
    df = (raw
          .pivot_table(index="datetimeUtc", columns="parameter",
                       values="value", aggfunc="mean")
          .reset_index())
    df.columns.name = None
    # ── Parse datetime ─────────────────────────────────────────
    df["datetime"] = pd.to_datetime(df["datetimeUtc"])
    df = df.sort_values("datetime").reset_index(drop=True)
    # ── Lag features ───────────────────────────────────────────
    df["pm25_lag1"] = df["pm25"].shift(1)
    df["pm25_lag2"] = df["pm25"].shift(2)
    df["pm25_lag3"] = df["pm25"].shift(3)
    # ── Rolling mean (trên dữ liệu đã biết, shift để tránh leak) ──
    df["pm25_roll3"] = df["pm25"].rolling(3, min_periods=1).mean().shift(1)
    df["pm25_roll6"] = df["pm25"].rolling(6, min_periods=1).mean().shift(1)
    # ── Time feature ───────────────────────────────────────────
    df["hour"] = df["datetime"].dt.hour
    # ── Drop NaN rows do lag ───────────────────────────────────
    df = df.dropna(subset=FEATURE_COLS + [TARGET]).reset_index(drop=True)
    return df

if __name__ == "__main__":
    df = build_features()
    df.to_csv("data/features.csv", index=False)
    print("=" * 55)
    print("  BƯỚC 1 HOÀN TẤT – Feature Engineering")
    print("=" * 55)
    print(f"  Số mẫu      : {len(df)}")
    print(f"  Khoảng thời gian: {df['datetimeUtc'].iloc[0][:10]}"
          f" → {df['datetimeUtc'].iloc[-1][:10]}")
    print(f"\n  10 đặc trưng:")
    for i, f in enumerate(FEATURE_COLS, 1):
        print(f"    {i:2d}. {f}")
    print(f"\n  PM2.5 (µg/m³):")
    print(f"    Min  : {df[TARGET].min():.2f}")
    print(f"    Max  : {df[TARGET].max():.2f}")
    print(f"    Mean : {df[TARGET].mean():.2f}")
    print(f"\n  Lưu data/features.csv")
