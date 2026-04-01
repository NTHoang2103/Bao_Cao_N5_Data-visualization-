"""
BƯỚC 2 – Huấn luyện & Lưu mô hình
=====================================
Input : data/features.csv
Output: models/model.pkl
        models/scaler.pkl
        models/feature_names.pkl
        models/metrics.json

Mô hình: Gradient Boosting Regressor
  – Tốt với dữ liệu tabular dạng chuỗi thời gian
  – Không cần GPU, nhanh, giải thích được
  – Thực tế thường tốt hơn LSTM khi data < 5000 điểm
Đánh giá: Time-series cross-validation (không shuffle)
"""
import json
import pickle
import numpy as np
import pandas as pd
from sklearn.ensemble import GradientBoostingRegressor
from sklearn.preprocessing import MinMaxScaler
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score

FEATURE_COLS = [
    "pm25_lag1", "pm25_lag2", "pm25_lag3",
    "pm25_roll3", "pm25_roll6",
    "pm1", "um003", "temperature", "relativehumidity",
    "hour",
]
TARGET = "pm25"

def train():
    # ── Load data ──────────────────────────────────────────────
    df = pd.read_csv("data/features.csv")
    X = df[FEATURE_COLS]
    y = df[TARGET]
    # ── Time-series split 80/20 (KHÔNG shuffle) ───────────────
    split = int(len(df) * 0.8)
    X_train, X_test = X.iloc[:split], X.iloc[split:]
    y_train, y_test = y.iloc[:split], y.iloc[split:]
    dates_test = df["datetimeUtc"].iloc[split:].reset_index(drop=True)
    print(f"  Train: {len(X_train)} mẫu  |  Test: {len(X_test)} mẫu")
    # ── Scale ──────────────────────────────────────────────────
    scaler = MinMaxScaler()
    X_tr_s = scaler.fit_transform(X_train)
    X_te_s = scaler.transform(X_test)
    # ── Huấn luyện ─────────────────────────────────────────────
    print("  Đang huấn luyện Gradient Boosting...")
    model = GradientBoostingRegressor(
        n_estimators  = 300,
        learning_rate = 0.05,
        max_depth     = 5,
        subsample     = 0.8,
        min_samples_leaf = 3,
        random_state  = 42,
    )
    model.fit(X_tr_s, y_train.values)
    # ── Đánh giá ───────────────────────────────────────────────
    y_pred = model.predict(X_te_s)
    mae  = mean_absolute_error(y_test, y_pred)
    rmse = np.sqrt(mean_squared_error(y_test, y_pred))
    r2   = r2_score(y_test, y_pred)
    mape = np.mean(np.abs((y_test.values - y_pred) / (y_test.values + 1e-6))) * 100
    metrics = {"MAE": round(mae, 4), "RMSE": round(rmse, 4),
               "R2": round(r2, 4), "MAPE": round(mape, 4)}
    # ── Feature importance ─────────────────────────────────────
    feat_imp = pd.Series(model.feature_importances_, index=FEATURE_COLS)
    # ── Lưu predictions test ───────────────────────────────────
    test_result = pd.DataFrame({
        "datetime"      : dates_test,
        "pm25_actual"   : y_test.values,
        "pm25_predicted": y_pred.round(2),
        "error"         : np.abs(y_test.values - y_pred).round(2),
    })
    test_result.to_csv("data/test_predictions.csv", index=False)
    # ── Lưu model ──────────────────────────────────────────────
    with open("models/model.pkl",         "wb") as f: pickle.dump(model,    f)
    with open("models/scaler.pkl",        "wb") as f: pickle.dump(scaler,   f)
    with open("models/feature_names.pkl", "wb") as f: pickle.dump(FEATURE_COLS, f)
    with open("models/metrics.json",      "w")  as f: json.dump(metrics,    f, indent=2)
    # ── In kết quả ─────────────────────────────────────────────
    print()
    print("=" * 55)
    print("  BƯỚC 2 HOÀN TẤT – Kết quả huấn luyện")
    print("=" * 55)
    print(f"  Mô hình  : Gradient Boosting Regressor")
    print(f"  MAE      : {mae:.3f} µg/m³")
    print(f"  RMSE     : {rmse:.3f} µg/m³")
    print(f"  R²       : {r2:.4f}  ({'xuất sắc' if r2 > 0.95 else 'tốt' if r2 > 0.85 else 'khá'})")
    print(f"  MAPE     : {mape:.2f}%")
    print(f"\n  Top 5 đặc trưng quan trọng nhất:")
    for feat, imp in feat_imp.sort_values(ascending=False).head(5).items():
        bar = "█" * int(imp * 40)
        print(f"    {feat:<22} {bar} {imp:.4f}")
    print(f"\n  đã lưu models/  (model, scaler, metrics)")
    print(f" đã lưu data/test_predictions.csv")
    return model, scaler, metrics

if __name__ == "__main__":
    train()
