# PostgreSQL Source Database

Thư mục này dùng để khởi tạo PostgreSQL làm nguồn dữ liệu cho pipeline.

## Files

* `init.sql`: Tạo 9 bảng cấu trúc Olist ban đầu trong PostgreSQL.
* `bootstrap_olist.sql`: Nạp toàn bộ dữ liệu lịch sử từ các file CSV vào PostgreSQL (Initial Bootstrap).
* `setup_simulator.sql`: Khởi tạo kho `orders_raw` và các bảng active rỗng phục vụ nạp giao dịch theo dòng thời gian (`feed_data.bat`).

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

### 1. Nạp dữ liệu lịch sử ban đầu (Initial Bootstrap)
Chỉ chạy bootstrap khi database chưa có dữ liệu và muốn nạp toàn bộ một lần từ CSV:

```powershell
docker exec -it source_db psql -U admin -d olist_db -f /scripts/bootstrap_olist.sql
```

### 2. Mô phỏng nạp dữ liệu theo trình tự thời gian (Chronological Feeder)
Phục vụ kịch bản kiểm thử luồng dữ liệu phát sinh theo ngày/tuần (tương thích `run_auto/feed_data.bat`):

```powershell
# Chạy bộ nạp tự động (sẽ tự động kích hoạt setup_simulator.sql nếu chưa khởi tạo):
.\run_auto\feed_data.bat --status     # Xem trạng thái kho
.\run_auto\feed_data.bat              # Nạp 1 ngày tiếp theo
.\run_auto\feed_data.bat 2            # Nạp 2 ngày tiếp theo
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
