# Hướng Dẫn Bộ Script Tự Động Hóa (Tầng Bronze / Đồng)

Thư mục `run_auto` chứa các script `.bat` giúp thao tác nhanh quy trình mô phỏng dữ liệu và nạp dữ liệu tầng Bronze (Đồng) mà không cần nhập các lệnh Spark thủ công.

---

## 1. Cấu Trúc Script

```text
run_auto/
├── feed_data.bat      # Bơm dữ liệu giao dịch mô phỏng theo dòng thời gian thực tế vào PostgreSQL
├── run_bronze.bat     # Tự động nạp dữ liệu từ PostgreSQL vào Bronze Delta Lake
└── README.md          # Tài liệu hướng dẫn sử dụng
```

---

## 2. Mô Phỏng Dòng Dữ Liệu (`feed_data.bat`)

Công cụ mô phỏng phát sinh đơn hàng E-Commerce thực tế theo trình tự thời gian. Dữ liệu được trích xuất từ kho đơn hàng lịch sử và nạp dần vào database hoạt động.

### Bảng Lệnh Sử Dụng:

| Mục Đích | Câu Lệnh | Mô Tả |
| :--- | :--- | :--- |
| **Kiểm tra trạng thái** | `.\run_auto\feed_data.bat --status` | Xem ngày hiện tại trong DB, ngày tiếp theo sẵn sàng nạp và số đơn còn lại trong kho |
| **Nạp 1 ngày (Mặc định)** | `.\run_auto\feed_data.bat` | Nạp đúng số lượng đơn hàng phát sinh trong 1 ngày tiếp theo |
| **Nạp N ngày tùy chọn** | `.\run_auto\feed_data.bat --days 3` | Nạp đơn hàng của 3 ngày tiếp theo |
| **Nạp số lượng đơn chính xác** | `.\run_auto\feed_data.bat --count 50` | Nạp đúng 50 đơn hàng tiếp theo theo thứ tự thời gian |
| **Dòng chảy liên tục (Stream)** | `.\run_auto\feed_data.bat --stream` | Tự động nạp từng ngày tuần tự (nhấn `Ctrl + C` để dừng, lần sau chạy tiếp tục mốc đã dừng) |
| **Tùy chỉnh chu kỳ Stream** | `.\run_auto\feed_data.bat --stream --interval 3` | Mỗi 3 giây đẩy dữ liệu của 1 ngày tiếp theo |
| **Reset về ban đầu** | `.\run_auto\feed_data.bat --reset` | Dọn dẹp dữ liệu về 0 đơn để bắt đầu lại từ ngày đầu tiên (2016-09-04) |

---

## 3. Nạp Dữ Liệu Tầng Bronze (`run_bronze.bat`)

Tự động trích xuất dữ liệu từ PostgreSQL và nạp vào Bronze Delta Lake (`s3a://lakehouse/bronze/`):

### Các Cách Chạy:

1. **Nạp tăng trưởng thông thường (Chạy 1 lần):**
   ```powershell
   .\run_auto\run_bronze.bat
   ```
   - Lần đầu chạy khi Lakehouse trống: Tự động nạp toàn bộ 9 bảng (Initial Load).
   - Các lần chạy sau: Tự động phát hiện mốc thời gian mới nhất (High Watermark) để nạp các đơn mới. Nếu không có dữ liệu mới, script tự động dừng ngay lập tức (Gatekeeper).

2. **Chế độ nạp liên tục (Continuous Streaming Loop):**
   ```powershell
   .\run_auto\run_bronze.bat --continuous --interval 5 --no-pause
   ```
   - Chạy vòng lặp ngầm: Cứ mỗi 5 giây quét một lần. Khi có đơn mới bơm vào PostgreSQL từ `feed_data.bat`, script sẽ tự động đồng bộ ngay vào Bronze.
   - Nhấn `Ctrl + C` để dừng bất cứ lúc nào.

3. **Chế độ không chờ bấm phím (`--no-pause` hoặc `-np`):**
   ```powershell
   .\run_auto\run_bronze.bat -np
   ```
   - Thích hợp khi gắn vào cron job hoặc Airflow scheduler.
