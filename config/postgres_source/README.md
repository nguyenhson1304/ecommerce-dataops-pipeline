# PostgreSQL Source Database

Thư mục này dùng để khởi tạo PostgreSQL làm nguồn dữ liệu cho pipeline.

## Files

* `init.sql`: tạo 9 bảng Olist trong PostgreSQL.
* `bootstrap_olist.sql`: load dữ liệu lịch sử từ CSV vào PostgreSQL.

## Data Flow

```text
Olist CSV
   ↓
PostgreSQL
   ↓
Spark JDBC
   ↓
Bronze Delta
   ↓
MinIO
```

## Start PostgreSQL

```powershell
docker compose up -d source_db
```

## Load Olist Data

Chỉ chạy bootstrap khi database chưa có dữ liệu:

```powershell
docker exec -it source_db psql -U admin -d olist_db -f /scripts/bootstrap_olist.sql
```

## Check Tables

```powershell
docker exec -it source_db psql -U admin -d olist_db -c "\dt"
```

PostgreSQL gồm 9 bảng:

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

## Connection

Trong Docker:

```text
Host: source_db
Port: 5432
Database: olist_db
User: admin
```

Từ máy host:

```text
Host: localhost
Port: 5433
Database: olist_db
```

`bootstrap_olist.sql` chỉ dùng cho lần load dữ liệu lịch sử ban đầu. Dữ liệu mới sau này sẽ được thêm vào PostgreSQL và ingest sang Bronze bằng Spark.
