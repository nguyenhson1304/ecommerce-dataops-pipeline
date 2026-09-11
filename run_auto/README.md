# Run Automation Scripts

Thư mục `run_auto` chứa các script hỗ trợ chạy nhanh các pipeline và tác vụ vận hành của project mà không cần nhớ các lệnh `spark-submit` dài.

Các script trong thư mục này không dùng để thay thế Airflow. Chúng chủ yếu phục vụ development, testing và chạy thủ công trong quá trình xây dựng hệ thống.

---

## Folder Structure

```text
run_auto/
├── run_bronze.bat
└── README.md
```

Trong các giai đoạn sau có thể mở rộng thành:

```text
run_auto/
├── run_bronze.bat
├── verify_bronze.bat
├── run_silver.bat
├── run_gold.bat
├── run_pipeline.bat
└── README.md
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
        v
Delta Lake
        |
        v
MinIO
s3a://lakehouse/bronze/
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
init.sql
bootstrap_olist.sql
README.md
```

---

## Current Loading Strategy

Trong Tuần 1, Bronze sử dụng:

```text
Full Load
```

Spark đọc toàn bộ dữ liệu hiện có trong PostgreSQL và ghi lại Bronze table.

Ở các giai đoạn sau, pipeline có thể được mở rộng sang:

```text
Incremental Load
Delta MERGE
Retry
Backfill
Airflow Orchestration
```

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

## Related Files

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
