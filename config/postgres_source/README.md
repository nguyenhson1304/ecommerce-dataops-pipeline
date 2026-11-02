# PostgreSQL Source Database (Nguồn Dữ Liệu)

Thư mục này dùng để khởi tạo PostgreSQL làm nguồn dữ liệu OLTP cho pipeline.

---

## 1. Danh Sách File

* `init.sql`: Tạo 9 bảng Olist và các bảng `_raw` lưu trữ toàn bộ dữ liệu lịch sử.
* `setup_simulator.sql`: Khởi tạo bảng `simulation_state` để ghi nhớ mốc thời gian và trạng thái dòng chảy mô phỏng.
* `bootstrap_olist.sql`: Nạp dữ liệu lịch sử từ CSV vào PostgreSQL.

---

## 2. Luồng Dữ Liệu Tầng Bronze (Đồng)

```text
Olist CSV
   ↓
PostgreSQL (_raw tables)
   ↓ (feed_transactions / feed_data.bat)
PostgreSQL Active Tables (olist_db)
   ↓ (01_ingest_bronze.py / High Watermark)
Bronze Delta Lake (s3a://lakehouse/bronze/)
```

---

## 3. Khởi Động PostgreSQL

```powershell
docker compose up -d source_db
```

### Kết Nối:
* **Trong mạng Docker:** Host: `source_db`, Port: `5432`, Database: `olist_db`, User: `admin`
* **Từ máy Host (Local):** Host: `localhost`, Port: `5433`, Database: `olist_db`, User: `admin`

---

## 4. Danh Sách 9 Bảng Nghiệp Vụ

```text
1. orders
2. order_items
3. order_payments
4. order_reviews
5. customers
6. products
7. sellers
8. geolocation
9. product_category_name_translation
```
