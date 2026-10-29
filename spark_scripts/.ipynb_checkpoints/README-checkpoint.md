# Spark Scripts

Thư mục `spark_scripts` chứa các PySpark script xử lý dữ liệu theo kiến trúc Medallion:

```text
Bronze
  ↓
Silver
  ↓
Gold
```

## Folder Structure

```text
spark_scripts/
├── 01_ingest_bronze.py
├── 02_transform_silver.py
├── 03_transform_gold.py
└── README.md
```

---

## 01_ingest_bronze.py

Đọc dữ liệu từ PostgreSQL qua JDBC và ghi vào Bronze trên MinIO dưới dạng Delta Lake.

```text
PostgreSQL
    ↓
Spark JDBC
    ↓
Add metadata
    ↓
Bronze Delta
```

Metadata:

```text
_ingested_at
_source_origin
```

Output:

```text
s3a://lakehouse/bronze/
```

---

## 02_transform_silver.py

Làm sạch và chuẩn hóa dữ liệu từ Bronze sang Silver.

Các xử lý chính:

```text
Type Casting
Data Cleaning
Deduplication
Foreign-key filtering
MERGE / Upsert
```

Metadata:

```text
_silver_processed_at
```

Output:

```text
s3a://lakehouse/silver/
```

---

## 03_transform_gold.py

Xây dựng Data Warehouse dạng Star Schema từ dữ liệu Silver.

Bao gồm:

```text
Dimensions
├── dim_customers
├── dim_products
├── dim_sellers
└── dim_date

Facts
├── fact_orders
└── fact_order_items
```

Các xử lý chính:

```text
Dimension Modeling
Fact Modeling
Aggregation
Derived Metrics
Primary Key Validation
```

Metadata:

```text
_gold_updated_at
```

Output:

```text
s3a://lakehouse/gold/
```
