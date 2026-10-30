# Run Automation Scripts

Thư mục `run_auto` chứa các script hỗ trợ chạy nhanh các pipeline và tác vụ vận hành của project mà không cần nhớ các lệnh `spark-submit` dài.

Các script trong thư mục này không dùng để thay thế Airflow. Chúng chủ yếu phục vụ development, testing và chạy thủ công trong quá trình xây dựng hệ thống.

---

## Folder Structure

```text
run_auto/
├── feed_data.bat       # [FEEDER / LOAD DATA] Nạp giao dịch mô phỏng theo trình tự thời gian vào PostgreSQL
├── run_bronze.bat      # Ingestion dữ liệu từ PostgreSQL vào Bronze Delta Lake
├── run_silver.bat      # Làm sạch kỹ thuật và MERGE INTO vào Silver Delta Lake
└── README.md
```

---

# feed_data.bat

`feed_data.bat` là bộ công cụ nạp dữ liệu giao dịch vào PostgreSQL `source_db` theo trình tự thời gian thực tế (Chronological Transaction Feeder).

### Các lệnh sử dụng:

```powershell
# 1. Kiểm tra trạng thái và mốc thời gian hiện tại trong DB
.\run_auto\feed_data.bat --status

# 2. Nạp 1 ngày tiếp theo (Mặc định)
.\run_auto\feed_data.bat

# 3. Nạp số ngày tùy chọn (Ví dụ: 2 ngày tiếp theo)
.\run_auto\feed_data.bat 2
# hoặc:
.\run_auto\feed_data.bat --days 2

# 4. Nạp theo tuần / theo tháng tiếp theo
.\run_auto\feed_data.bat --step week
.\run_auto\feed_data.bat --step month

# 5. Nạp chính xác số lượng đơn hàng tiếp theo
.\run_auto\feed_data.bat --count 50

# 6. Chạy dòng chảy thời gian liên tục (Real-Time Stream)
.\run_auto\feed_data.bat --stream
.\run_auto\feed_data.bat --stream --interval 3

# 7. Thử nghiệm kiểm thử Data Quality (Tiêm lỗi bất thường)
.\run_auto\feed_data.bat --inject-fault

# 8. Reset database về ban đầu
.\run_auto\feed_data.bat --reset
```

---

# run_bronze.bat

`run_bronze.bat` dùng để chạy Bronze ingestion pipeline.

Luồng xử lý:

```text
PostgreSQL source_db
        |
        | JDBC
        v
Apache Spark
        |
        | Add metadata
        | _ingested_at
        | _source_origin
        | _batch_id
        v
Delta Lake
        |
        v
MinIO
s3a://lakehouse/bronze/
```

Script hỗ trợ chạy ingestion toàn bộ hoặc theo từng batch cụ thể:

```powershell
# Ingest toàn bộ dữ liệu hiện có
.\run_auto\run_bronze.bat

# Ingest theo đợt cụ thể (lưu vết _batch_id)
.\run_auto\run_bronze.bat --batch-id 1

# Ingest riêng cho từng bảng
.\run_auto\run_bronze.bat --table orders
.\run_auto\run_bronze.bat --batch-id 1 --table orders
```

Script sẽ thực hiện:

```text
1. Kiểm tra các container cần thiết
2. Chuẩn bị Spark Ivy cache
3. Đọc MinIO credentials từ container
4. Chạy 01_ingest_bronze.py bằng spark-submit
```

---

## Required Containers

Trước khi chạy `run_bronze.bat`, các container sau phải đang hoạt động:

```text
source_db
minio_s3
spark_master
spark_worker
```

Có thể kiểm tra bằng:

```powershell
docker compose ps
```

---

## How to Run

### Option 1 - Double Click

Double-click:

```text
run_bronze.bat
```

### Option 2 - PowerShell

Từ project root:

```powershell
.\run_auto\run_bronze.bat
```

---

## Bronze Output

Sau khi pipeline chạy thành công, dữ liệu được lưu tại:

```text
s3a://lakehouse/bronze/
```

Dự kiến gồm 9 Delta tables:

```text
bronze/
├── customers/
├── geolocation/
├── orders/
├── order_items/
├── order_payments/
├── order_reviews/
├── products/
├── sellers/
└── product_category_translation/
```

Mỗi table được lưu dưới dạng Delta Lake.

Ví dụ:

```text
bronze/customers/
├── _delta_log/
└── part-*.parquet
```

---

## Bronze Metadata

Trong quá trình ingestion, pipeline bổ sung hai trường metadata:

```text
_ingested_at
_source_origin
```

Ví dụ:

```text
_source_origin =
postgresql://source_db:5432/olist_db/public/customers
```

`_ingested_at` ghi lại thời điểm dữ liệu được đưa vào tầng Bronze.

---

## Source Data

Bronze ingestion không đọc trực tiếp các file CSV Olist.

Luồng dữ liệu hiện tại:

```text
Olist CSV
    |
    | Initial Bootstrap
    v
PostgreSQL
    |
    | Bronze Ingestion
    v
Spark
    |
    v
Delta Lake
    |
    v
MinIO
```

CSV chỉ được sử dụng trong quá trình historical bootstrap ban đầu.

Sau khi bootstrap hoàn tất, PostgreSQL được xem là source system chính.

---

## Important

`run_bronze.bat` không thực hiện:

```text
CSV -> PostgreSQL bootstrap
```

Historical bootstrap được quản lý riêng tại:

```text
config/postgres_source/
```

Bao gồm:

```text
01_create_schema.sql
02_seed_csv_data.sql
README.md
```

---

## Loading Strategy

Bronze Ingestion ho tro 2 co che nap du lieu:

1. **Full Load (Toan bo du lieu ban dau)**:
   - Spark doc toan bo du lieu hien co trong PostgreSQL va ghi de vao Delta table (mode overwrite).
   - Thich hop khi vua bootstrap du lieu lich su tu CSV.

2. **Incremental Batch Ingestion (Nap noi tiep theo dot tu dong)**:
   - Ket hop voi bo nap `feed_data.bat`. Moi dot don hang moi duoc bom vao PostgreSQL tuong ung voi mot dot nap vao Bronze.
   - **Tu dong nhan dien Batch ID (Auto-Batch)**: He thong tu dong xac dinh dot nap moi nhat tu PostgreSQL (ingestion_batches) hoac tu dong tang so batch trong Bronze (max(_batch_id) + 1).
   - **Bo sung metadata kiem toan**: Gan them `_batch_id`, `_ingested_at`, `_source_origin`.
   - **Dam bao tinh Idempotent**: Chay lai cung mot batch se tu dong don dep ban ghi cu cua batch do truoc khi nap lai.

---

## Troubleshooting

Nếu script báo:

```text
BRONZE INGESTION FAILED
```

kiểm tra:

```powershell
docker compose ps
```

Đảm bảo các container sau đều ở trạng thái `Up`:

```text
source_db
minio_s3
spark_master
spark_worker
```

Kiểm tra Spark Worker:

```powershell
docker logs spark_worker --tail 100
```

Kiểm tra Spark Master:

```powershell
docker logs spark_master --tail 100
```

Kiểm tra PostgreSQL:

```powershell
docker exec source_db pg_isready -U admin -d olist_db
```

---

# run_silver.bat


`run_silver.bat` dung de thuc thi tang Silver (spark_scripts/02_transform_silver.py):
- Lam sach ky thuat: chuan hoa kieu du lieu, dinh dang timestamp UTC, trim khoang trang, zip code 5 chu so.
- Ap dung MERGE INTO Delta Lake dua tren Primary Key (dam bao tinh Idempotent - chong trung lap tuyet doi).

```powershell
.\run_auto\run_silver.bat
```

---

## Related Files

```text
run_auto/feed_data.bat
spark_scripts/simulator/feed_transactions.py
config/postgres_source/03_setup_stream_feeder.sql
```

Bo cong cu nap giao dich mo phong theo thoi gian vao PostgreSQL source_db.


```text
spark_scripts/01_ingest_bronze.py
```

Thực hiện logic:

```text
PostgreSQL
-> Spark JDBC
-> Add Bronze metadata
-> Delta Lake
-> MinIO
```

```text
spark_scripts/verify_bronze.py
```

Dùng để kiểm tra dữ liệu Bronze sau khi ingestion.

```text
docker-compose.yml
```

Quản lý các service hạ tầng như PostgreSQL, Spark và MinIO.
