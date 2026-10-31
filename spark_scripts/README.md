# Spark Scripts (Tầng Bronze / Đồng)

Thư mục `spark_scripts` chứa mã nguồn xử lý dữ liệu của Tầng Bronze (Đồng) trong kiến trúc Medallion Lakehouse:

```text
PostgreSQL Source (olist_db)
       ↓  (JDBC Stream / High Watermark)
Bronze Delta Lake (s3a://lakehouse/bronze/)
```

> **Lưu ý:** Giai đoạn hiện tại tập trung hoàn thiện và chuẩn hóa **Tầng Bronze (Đồng)**. Các tầng Silver và Gold sẽ được phát triển tiếp ở các giai đoạn sau.

---

## 1. Cấu Trúc Thư Mục

```text
spark_scripts/
├── 01_ingest_bronze.py             # Script chính: Nạp dữ liệu tự động từ PostgreSQL vào Bronze Delta Lake
├── check_metadata.py               # Script hỗ trợ: Đọc và kiểm tra nhanh metadata tầng Bronze
├── simulator/
│   └── feed_transactions.py        # Động cơ mô phỏng dòng thời gian giao dịch thực tế
└── README.md                       # Tài liệu hướng dẫn
```

---

## 2. Ingestion Tầng Bronze (`01_ingest_bronze.py`)

Nạp dữ liệu từ PostgreSQL qua JDBC vào MinIO (Delta Lake) bằng cơ chế **High Watermark tự động**, loại bỏ hoàn toàn tham số `batch_id` thủ công:

### Cách chạy:
```bash
# 1. Nạp toàn bộ các bảng (tự động nhận biết nạp lần đầu hay nạp tăng trưởng)
spark-submit ... spark_scripts/01_ingest_bronze.py

# 2. Nạp bảng đơn lẻ
spark-submit ... spark_scripts/01_ingest_bronze.py --table orders

# 3. Chế độ nạp liên tục (Micro-batch Streaming lặp lại mỗi 10 giây)
spark-submit ... spark_scripts/01_ingest_bronze.py --continuous --interval 10
```

### Nguyên Lý Vận Hành:
1. **High Watermark Tự Động:**
   - Đọc mốc `order_purchase_timestamp` mới nhất trong Bronze `orders`.
   - Chỉ kéo các đơn hàng mới hơn mốc này: `WHERE order_purchase_timestamp > '{last_watermark}'`.
2. **Change Gatekeeper:**
   - Nếu không có đơn hàng mới từ PostgreSQL, script tự dừng ngay lập tức, không tạo commit rác và tiết kiệm 100% tài nguyên CPU/ổ cứng.
3. **Chiến Lược Nạp 9 Bảng:**
   - `orders`: Lọc theo High Watermark.
   - `order_items`, `order_payments`, `order_reviews`: Lọc theo danh sách `order_id` mới qua Subquery pushdown.
   - `customers`, `products`, `sellers` (Master Data): Trích xuất thực thể mới phát sinh từ đợt đơn hàng này và ghi Append-Only.
   - `geolocation`, `product_category_name_translation` (Bảng tĩnh): Chỉ nạp 1 lần ban đầu (Initial Load), tự động bỏ qua ở toàn bộ các lần sau để tránh nhân đôi dữ liệu.
4. **Metadata:**
   - `_ingested_at`: Thời điểm nạp vào Lakehouse (UTC).
   - `_source_origin`: Chuỗi định danh nguồn gốc dữ liệu.
   - Đã loại bỏ hoàn toàn cột thừa `_batch_id`.
