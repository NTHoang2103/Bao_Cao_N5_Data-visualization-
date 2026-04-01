# Hệ thống Dự báo PM2.5 Thời gian Thực

## Tổng quan

Đây là một hệ thống hoàn chỉnh để dự báo nồng độ bụi mịn PM2.5 theo thời gian thực tại trạm quan trắc CMT8 (Cách Mạng Tháng Tám), TP. Hồ Chí Minh. Hệ thống sử dụng dữ liệu từ OpenAQ và áp dụng Machine Learning để dự báo chất lượng không khí.

### Đặc điểm nổi bật

- **Dự báo chính xác cao**: R² = 0.9986, MAE = 0.32 µg/m³
- **Xử lý streaming realtime**: Mô phỏng luồng dữ liệu Kafka
- **Feature Engineering không rò rỉ dữ liệu**: Lag features + Rolling statistics
- **REST API với FastAPI**: Endpoints để truy vấn dự báo và AQI
- **Phân loại AQI**: Theo chuẩn WHO 2021 và QCVN 05:2023
- **Trực quan hóa dữ liệu**: Notebook phân tích chi tiết với Matplotlib, Seaborn, Plotly

---

## Kiến trúc hệ thống

```
OpenAQ API → Producer (Kafka) → Consumer → Model → Prediction → REST API
                                    ↓
                            Feature Engineering
                            (10 features)
```

### Pipeline xử lý

1. **Feature Engineering** (`step1_features.py`): Tạo 10 đặc trưng từ dữ liệu thô
2. **Training** (`step2_train.py`): Huấn luyện mô hình Gradient Boosting
3. **Producer** (`step3_producer.py`): Giả lập stream dữ liệu (Kafka simulation)
4. **Consumer** (`step4_consumer.py`): Xử lý stream và dự báo realtime
5. **API** (`step5_api.py`): REST API để truy vấn kết quả

---

## Dữ liệu

### Nguồn dữ liệu
- **Trạm**: CMT8 (Cách Mạng Tháng Tám, TP.HCM)
- **Nguồn**: OpenAQ (Location ID: 3276359)
- **Thời gian**: 21/03/2025 - 02/05/2025
- **Số mẫu**: ~1000 điểm dữ liệu (1 giờ/lần)

### Các tham số đo lường

| Tham số | Mô tả | Đơn vị |
|---------|-------|--------|
| `pm25` | Nồng độ bụi mịn ≤ 2.5 µm (biến mục tiêu) | µg/m³ |
| `pm1` | Nồng độ bụi mịn ≤ 1 µm | µg/m³ |
| `um003` | Mật độ hạt bụi ≥ 0.3 µm | particles/cm³ |
| `temperature` | Nhiệt độ không khí | °C |
| `relativehumidity` | Độ ẩm tương đối | % |

### 10 đặc trưng được tạo ra

**Nhóm Lag (3 features):**
- `pm25_lag1`, `pm25_lag2`, `pm25_lag3`: Giá trị PM2.5 tại các thời điểm trước đó

**Nhóm Rolling Statistics (2 features):**
- `pm25_roll3`: Trung bình động 3 giờ
- `pm25_roll6`: Trung bình động 6 giờ

**Nhóm Cảm biến (4 features):**
- `pm1`, `um003`, `temperature`, `relativehumidity`

**Nhóm Thời gian (1 feature):**
- `hour`: Giờ trong ngày (0-23)

---

## Mô hình Machine Learning

### Thuật toán
**Gradient Boosting Regressor** (scikit-learn)

### Tại sao chọn Gradient Boosting?
- Hiệu quả cao với dữ liệu dạng bảng (tabular data)
- Không cần GPU, huấn luyện nhanh
- Giải thích được (feature importance)
- Thực tế thường tốt hơn LSTM khi data < 5000 điểm

### Hyperparameters

```python
n_estimators = 300
learning_rate = 0.05
max_depth = 5
subsample = 0.8
min_samples_leaf = 3
```

### Kết quả đánh giá

| Metric | Giá trị | Ý nghĩa |
|--------|---------|---------|
| **MAE** | 0.32 µg/m³ | Sai số tuyệt đối trung bình |
| **RMSE** | 0.55 µg/m³ | Căn bậc hai sai số bình phương |
| **R²** | 0.9986 | Độ chính xác (99.86%) |
| **MAPE** | 1.01% | Sai số phần trăm trung bình |

### Đánh giá
- **Time-series split**: 80% train / 20% test (không shuffle)
- **Không có data leakage**: Tất cả features được tính toán dựa trên dữ liệu quá khứ

---

## Cài đặt và Chạy

### Yêu cầu hệ thống
- Python 3.8+
- pip hoặc conda

### Bước 1: Cài đặt dependencies

```bash
cd pm25_v2
pip install -r requirements.txt
```

### Bước 2: Chạy toàn bộ pipeline

```bash
python run_all.py
```

Lệnh này sẽ thực hiện:
1. Feature engineering
2. Huấn luyện mô hình
3. Giả lập producer (250 messages)
4. Consumer + dự báo realtime (250 predictions)
5. Hiển thị tổng kết

### Bước 3: Chạy từng bước riêng lẻ (tùy chọn)

```bash
# Bước 1: Feature Engineering
python run_all.py --step 1

# Bước 2: Huấn luyện mô hình
python run_all.py --step 2

# Bước 3: Producer
python run_all.py --step 3

# Bước 4: Consumer + Prediction
python run_all.py --step 4

# Bước 5: Khởi động API
python run_all.py --step 5
```

### Bước 4: Khởi động REST API

```bash
uvicorn step5_api:app --reload --port 8000
```

Hoặc:

```bash
python step5_api.py
```

---

## REST API

### Endpoints

#### 1. Trang chủ
```
GET /
```
Trả về thông tin cơ bản về API.

#### 2. Dự báo PM2.5
```
POST /predict
Content-Type: application/json

{
  "pm25_lag1": 32.5,
  "pm25_lag2": 31.8,
  "pm25_lag3": 33.2,
  "pm25_roll3": 32.5,
  "pm25_roll6": 32.1,
  "pm1": 22.3,
  "um003": 4500.0,
  "temperature": 30.5,
  "relativehumidity": 48.0,
  "hour": 14
}
```

**Response:**
```json
{
  "pm25_predicted": 32.45,
  "aqi_level": "TRUNG BÌNH",
  "advice": "Nhóm nhạy cảm hạn chế ra ngoài",
  "timestamp": "2025-04-01T10:30:00Z"
}
```

#### 3. Lấy dự báo gần nhất
```
GET /latest?n=10
```
Trả về 10 dự báo gần nhất từ streaming.

#### 4. AQI hiện tại
```
GET /aqi
```
Trả về chỉ số AQI và lời khuyên hiện tại.

### Swagger UI
Truy cập: `http://localhost:8000/docs`

---

## Phân loại AQI

Hệ thống phân loại chất lượng không khí theo chuẩn WHO 2021 và QCVN 05:2023:

| PM2.5 (µg/m³) | Mức độ | Lời khuyên |
|---------------|--------|------------|
| 0 - 12 | **TỐT** | Có thể hoạt động bình thường ngoài trời |
| 12 - 35.4 | **TRUNG BÌNH** | Nhóm nhạy cảm hạn chế ra ngoài |
| 35.4 - 55.4 | **KÉM** | Người già, trẻ em nên ở trong nhà |
| 55.4 - 150.4 | **XẤU** | Mọi người hạn chế hoạt động ngoài trời |
| > 150.4 | **NGUY HIỂM** | Tránh toàn bộ hoạt động ngoài trời |

---

## Cấu trúc thư mục

```
Project_N5/
├── data/
│   ├── raw_data.csv              # Dữ liệu thô từ OpenAQ
│   ├── features.csv              # Dữ liệu sau feature engineering
│   └── test_predictions.csv      # Kết quả dự báo trên tập test
├── models/
│   ├── model.pkl                 # Mô hình đã huấn luyện
│   ├── scaler.pkl                # MinMaxScaler
│   ├── feature_names.pkl         # Danh sách tên features
│   └── metrics.json              # Metrics đánh giá
├── streaming/
│   ├── buffer.jsonl              # Buffer dữ liệu từ producer
│   └── predictions.jsonl         # Kết quả dự báo realtime
├── step1_features.py             # Feature engineering
├── step2_train.py                # Huấn luyện mô hình
├── step3_producer.py             # Kafka producer (simulation)
├── step4_consumer.py             # Kafka consumer + prediction
├── step5_api.py                  # FastAPI REST API
├── run_all.py                    # Script chạy toàn bộ pipeline
├── requirements.txt              # Dependencies
└── Bao_Cao_KT_Hoc_Phan_DataVissualization_Nhom5.ipynb  # Notebook phân tích
```

---

## Notebook phân tích

File `Bao_Cao_KT_Hoc_Phan_DataVissualization_Nhom5.ipynb` chứa:

### Nội dung chính
1. **Lý thuyết trực quan hóa dữ liệu**
   - Tầm quan trọng của visualization trong phân tích PM2.5
   - Hệ sinh thái thư viện: Matplotlib, Seaborn, Plotly

2. **Phân tích dữ liệu thực tế**
   - Biểu đồ cột (Bar Chart): So sánh PM2.5 theo thứ
   - Time-series plot: Xu hướng theo thời gian
   - Heatmap: Phân tích chu kỳ giờ × ngày
   - Correlation matrix: Tương quan giữa các biến
   - Boxplot: Phân phối theo giờ trong ngày

3. **Insights quan trọng**
   - Phát hiện chu kỳ ngày (cao vào rạng sáng 0h-4h)
   - Tương quan mạnh giữa PM1 và PM2.5
   - Ảnh hưởng của nhiệt độ và độ ẩm

### Chạy notebook

```bash
jupyter notebook Bao_Cao_KT_Hoc_Phan_DataVissualization_Nhom5.ipynb
```

---

## Chế độ REAL Kafka (Tùy chọn)

Mặc định, hệ thống chạy ở chế độ **SIM** (simulation) - đọc dữ liệu lịch sử và ghi ra file JSONL.

### Chuyển sang chế độ REAL

1. **Cài đặt Kafka**
```bash
pip install kafka-python
```

2. **Chạy Kafka broker**
```bash
docker-compose up -d kafka
```

3. **Cấu hình trong code**

Trong `step3_producer.py` và `step4_consumer.py`:
```python
USE_REAL_KAFKA = True
OPENAQ_API_KEY = "your_api_key_here"  # Đăng ký tại explore.openaq.org
```

4. **Chạy producer và consumer**
```bash
# Terminal 1: Producer
python step3_producer.py

# Terminal 2: Consumer
python step4_consumer.py
```

---

## Use Cases

### 1. Cảnh báo sức khỏe cộng đồng
- Dự báo trước các đợt ô nhiễm cao
- Gửi cảnh báo cho người dân qua app/website

### 2. Nghiên cứu môi trường
- Phân tích xu hướng ô nhiễm không khí
- Đánh giá hiệu quả các biện pháp giảm ô nhiễm

### 3. Tích hợp vào hệ thống IoT
- Kết nối với cảm biến thực tế
- Hiển thị realtime trên dashboard

### 4. Giáo dục và đào tạo
- Minh họa pipeline ML hoàn chỉnh
- Thực hành streaming data processing

---

## Công nghệ sử dụng

| Công nghệ | Mục đích |
|-----------|----------|
| **Python 3.8+** | Ngôn ngữ lập trình chính |
| **Pandas** | Xử lý dữ liệu |
| **NumPy** | Tính toán số học |
| **scikit-learn** | Machine Learning |
| **FastAPI** | REST API framework |
| **Uvicorn** | ASGI server |
| **Matplotlib/Seaborn/Plotly** | Trực quan hóa |
| **Kafka (optional)** | Message streaming |

---

## Ghi chú kỹ thuật

### Tránh Data Leakage
- Tất cả lag features được shift đúng cách
- Rolling statistics chỉ sử dụng dữ liệu quá khứ
- Time-series split (không shuffle)

### Sliding Window trong Consumer
- Giữ buffer 6 điểm gần nhất
- Tính toán features realtime
- Không cần lưu toàn bộ lịch sử

### Feature Importance
Top 5 features quan trọng nhất:
1. `pm25_lag1` (giá trị PM2.5 giờ trước)
2. `pm25_roll3` (trung bình 3 giờ)
3. `pm1` (bụi mịn PM1)
4. `pm25_lag2`
5. `temperature`

---

## Đóng góp

Sinh viên thực hiện:
- **Nguyễn Thanh Hoàng** - 65TTNT
- **Phạm Thị Quỳnh Giao** - 65TTNT

Giảng viên hướng dẫn:
- **Hoàng Văn Quý**

Môn học: **Trực quan hóa Dữ liệu**

---

## Liên hệ

Nếu có câu hỏi hoặc góp ý, vui lòng liên hệ qua:
- Email: [email của bạn]
- GitHub Issues: [link repository]

---

## License

Dự án này được phát triển cho mục đích học tập và nghiên cứu.

---

- **OpenAQ** - Cung cấp dữ liệu chất lượng không khí miễn phí
- **scikit-learn** - Thư viện ML mạnh mẽ
- **FastAPI** - Framework API hiện đại


