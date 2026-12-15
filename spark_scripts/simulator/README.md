# Transaction Simulator & Chaos Fault Injection

Bộ mô phỏng phát sinh giao dịch E-Commerce thực tế từ PostgreSQL nguồn vào hệ thống, tích hợp cơ chế **Chaos Engineering / Fault Injection** nhằm thử thách và chứng minh năng lực của Data Quality Gate.

---

## 1. Chức năng chính

- **Mô phỏng phát sinh đơn hàng:** Nạp đơn hàng từ kho lưu trữ `orders_raw` sang bảng `orders` của PostgreSQL theo đúng trình tự thời gian thực tế (`order_purchase_timestamp`).
- **Lựa chọn chế độ nạp:** Nạp theo số ngày nghiệp vụ (`--days`), theo số lượng đơn (`--count`), hoặc nạp liên tục (`--continuous`).
- **Chaos Fault Injection:** Chủ động tiêm dữ liệu dị thường / dữ liệu bẩn với 6 nhóm lỗi thực tế:
  - `payment`: Số tiền thanh toán âm (`payment_value < 0`).
  - `price`: Giá bán sản phẩm âm (`price < 0`).
  - `status`: Trạng thái đơn hàng không hợp lệ (ví dụ: `'unknown_chaos_status'`).
  - `review`: Điểm đánh giá ngoài dải 1–5 (ví dụ: 0 hoặc 6 sao).
  - `zip`: Mã bưu chính sai độ dài (khác 5 chữ số).
  - `installments`: Số kỳ trả góp là số âm.
  - `random`: Lựa chọn ngẫu nhiên 1 trong 6 loại lỗi trên.

---

## 2. Hướng dẫn chạy

### Cách 1: Sử dụng file batch tự động (Khuyến nghị trên Windows)

Chạy từ thư mục gốc của dự án:

```powershell
# 1. Nạp đơn hàng sạch thông thường (mặc định 1 ngày)
.\run_auto\feed_data.bat --days 1

# 2. Nạp số lượng đơn hàng cụ thể (ví dụ: 50 đơn)
.\run_auto\feed_data.bat --count 50

# 3. Nạp dữ liệu có tiêm lỗi ngẫu nhiên (dùng để test Data Quality Gate)
.\run_auto\feed_data.bat --inject-fault --fault-type random

# 4. Nạp dữ liệu có tiêm lỗi giá âm cụ thể
.\run_auto\feed_data.bat --inject-fault --fault-type price

# 5. Chạy mô phỏng nạp liên tục theo chu kỳ giây (nhấn Ctrl+C để dừng)
.\run_auto\feed_data.bat --continuous --interval 5
```

### Cách 2: Chạy trực tiếp bằng Python

```powershell
python spark_scripts/simulator/feed_transactions.py --days 1
python spark_scripts/simulator/feed_transactions.py --inject-fault --fault-type random
```

---

## 3. Cấu trúc mã nguồn

- `feed_transactions.py`: Toàn bộ logic kết nối PostgreSQL, phân đoạn thời gian, và các hàm tiêm lỗi `inject_fault()`.