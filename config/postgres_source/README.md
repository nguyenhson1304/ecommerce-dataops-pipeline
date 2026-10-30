# PostgreSQL Source Database (`source_db`)

Thư mục này quản lý cấu hình và các kịch bản SQL thiết lập cơ sở dữ liệu nguồn Olist (OLTP) trên PostgreSQL phục vụ cho pipeline nạp dữ liệu Bronze.

---

## 1. Danh sách Script SQL theo Thứ Tự

| Script | Thứ tự | Vai trò | Mô tả |
| :--- | :---: | :--- | :--- |
| **`01_create_schema.sql`** | 1 | Khởi tạo cấu trúc | Tạo 9 bảng dữ liệu Olist ban đầu khi container khởi chạy lần đầu. |
| **`02_seed_csv_data.sql`** | 2 | Nạp dữ liệu mẫu | Nạp 100% dữ liệu lịch sử từ các file CSV (`/data/*.csv`) vào database. |
| **`03_setup_stream_feeder.sql`** | 3 | Tách kho mô phỏng | Đổi tên các bảng đầy đủ sang `_raw`, tạo các bảng active rỗng để phục vụ nạp theo ngày. |

---

## 2. Quy Trình Khởi Tạo Khi Chạy Lại Từ Đầu (From Scratch)

Khi bạn xóa sạch dữ liệu/volume và muốn dựng lại hệ thống nguồn từ con số 0:

### Trình tự bản chất:
$$\text{01\_create\_schema.sql} \longrightarrow \text{02\_seed\_csv\_data.sql} \longrightarrow \text{03\_setup\_stream\_feeder.sql} \longrightarrow \text{feed\_data.bat}$$

### Thao tác thực tế (Tối ưu chỉ 3 lệnh):

* **Bước 1: Khởi động container PostgreSQL**
  ```powershell
  docker compose up -d source_db
  ```
  *(Docker sẽ **tự động chạy file `01_create_schema.sql`** qua volume `/docker-entrypoint-initdb.d/` để tạo sẵn 9 bảng rỗng).*

* **Bước 2: Nạp dữ liệu mẫu ban đầu từ CSV vào database**
  ```powershell
  docker exec -it source_db psql -U admin -d olist_db -f /scripts/02_seed_csv_data.sql
  ```
  *(Lệnh này đổ toàn bộ 100% dữ liệu lịch sử từ các file CSV trong `/data/` vào 9 bảng).*

* **Bước 3: Bắt đầu bơm dữ liệu mô phỏng theo ngày**
  ```powershell
  .\run_auto\feed_data.bat
  ```
  *(Bạn **không cần chạy tay file `03_setup_stream_feeder.sql`**. Ngay khi gõ `feed_data.bat`, hệ thống sẽ tự kiểm tra: nếu thấy kho `orders_raw` chưa có, nó sẽ **tự động kích hoạt file 03** để tách bảng thô ra, rồi tự động bơm luôn đơn hàng của ngày đầu tiên).*

---

## 3. Các Cách Vận Hành Thường Dùng

### Cách 1: Vận hành Tự Động bằng Script (Khuyên dùng)
Dùng bộ công cụ tự động hóa trong thư mục `run_auto`:
```powershell
.\run_auto\feed_data.bat -status  # Xem trạng thái số đơn và mốc thời gian hiện tại
.\run_auto\feed_data.bat          # Bơm tiếp đơn hàng của 1 ngày tiếp theo
.\run_auto\feed_data.bat -days 3  # Bơm tiếp đơn hàng của 3 ngày tiếp theo
.\run_auto\feed_data.bat -minutes 5 # Tự động: Cứ mỗi 5 phút tự nạp 1 ngày tiếp theo (Ctrl + C để dừng)
.\run_auto\feed_data.bat -reset   # Reset toàn bộ các bảng active về 0 để test lại
```

### Cách 2: Vận hành Thủ Công Từng Bước (Manual)
Dành cho trường hợp muốn can thiệp trực tiếp bằng câu lệnh SQL:
* **Chạy tạo schema thủ công:**
  ```powershell
  docker exec -i source_db psql -U admin -d olist_db < config/postgres_source/01_create_schema.sql
  ```
* **Chạy nạp CSV thủ công:**
  ```powershell
  docker exec -it source_db psql -U admin -d olist_db -f /scripts/02_seed_csv_data.sql
  ```
* **Chạy tách kho mô phỏng thủ công:**
  ```powershell
  docker exec -i source_db psql -U admin -d olist_db < config/postgres_source/03_setup_stream_feeder.sql
  ```

---

## 4. Thông Tin Kết Nối (Connection Info)

* **Mạng nội bộ Docker:** Host: `source_db` | Port: `5432` | Database: `olist_db` | User: `admin` | Password: `password123`
* **Từ máy chủ ngoài (Host):** Host: `localhost` | Port: `5433` (được ánh xạ cổng 5433 để tránh xung đột với PostgreSQL của Airflow)

Kiểm tra danh sách bảng nhanh từ terminal:
```powershell
docker exec -it source_db psql -U admin -d olist_db -c "\dt"
```