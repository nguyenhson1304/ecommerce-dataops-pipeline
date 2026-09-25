# Run Automation Scripts

Thư mục `run_auto` chứa các script `.bat` giúp chạy nhanh các pipeline của project mà không cần nhớ lệnh `spark-submit` dài.

Các script này dùng cho development, testing và chạy thủ công; không thay thế Airflow.

## Folder Structure

```text
run_auto/
├── run_bronze.bat
├── run_silver.bat
├── run_gold.bat
└── README.md
```

## Pipeline Flow

```text
PostgreSQL
    ↓
Bronze
    ↓
Silver
    ↓
Gold
```

Dữ liệu được lưu trên MinIO dưới dạng Delta Lake:

```text
s3a://lakehouse/
├── bronze/
├── silver/
└── gold/
```

---

## run_bronze.bat

Chạy Bronze ingestion:

```text
PostgreSQL
    ↓ JDBC
Spark
    ↓
Add metadata
    ↓
Delta Lake
    ↓
MinIO Bronze
```

Metadata được thêm:

```text
_ingested_at
_source_origin
```

Chạy:

```powershell
.\run_auto\run_bronze.bat
```

Output:

```text
s3a://lakehouse/bronze/
```

Gồm 9 bảng:

```text
customers
geolocation
orders
order_items
order_payments
order_reviews
products
sellers
product_category_translation
```

---

## run_silver.bat

Chuyển dữ liệu từ Bronze sang Silver:

```text
Bronze
    ↓
Cleaning
Type Casting
Deduplication
MERGE / Upsert
    ↓
Silver
```

Chạy:

```powershell
.\run_auto\run_silver.bat
```

Output:

```text
s3a://lakehouse/silver/
```

Silver gồm 9 bảng đã được làm sạch và chuẩn hóa.

---

## run_gold.bat

Xây dựng Data Warehouse dạng Star Schema từ Silver.

```text
Silver
    ↓
Dimension Modeling
Fact Modeling
Aggregation
Derived Metrics
    ↓
Gold
```

Chạy:

```powershell
.\run_auto\run_gold.bat
```

Output:

```text
s3a://lakehouse/gold/
```

Gồm:

```text
dim_customers
dim_products
dim_sellers
dim_date
fact_orders
fact_order_items
```

Tất cả bảng Gold có metadata:

```text
_gold_updated_at
```

Gold hiện được rebuild bằng `overwrite` từ dữ liệu Silver hiện tại.

---

## Required Containers

Bronze cần:

```text
source_db
minio_s3
spark_master
spark_worker
```

Silver và Gold cần:

```text
minio_s3
spark_master
spark_worker
```

Kiểm tra:

```powershell
docker compose ps
```

---

## Related Files

```text
spark_scripts/01_ingest_bronze.py
spark_scripts/02_transform_silver.py
spark_scripts/03_transform_gold.py
```

Luồng tổng thể:

```text
Olist CSV
    ↓ Bootstrap
PostgreSQL
    ↓
Bronze
    ↓
Silver
    ↓
Gold Star Schema
```