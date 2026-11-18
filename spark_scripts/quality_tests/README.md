# Data Quality Gate (Great Expectations)

Bộ kiểm soát chất lượng dữ liệu tự động (Quality Gate) áp dụng công nghệ **Great Expectations** và chuẩn quản trị chất lượng **DAMA-DMBOK / ISO/IEC 25012** cho kiến trúc Medallion Lakehouse.

---

## 1. Nguyên lý hoạt động (Fail-Fast Circuit Breaker)

- **Vị trí trong Pipeline:** Nằm giữa tầng Silver và tầng Gold:  
  `Bronze` $\rightarrow$ `Silver` $\rightarrow$ **`[Quality Gate]`** $\rightarrow$ `Gold` $\rightarrow$ `BI Dashboard`.
- **Không tự ý sửa dữ liệu:** Nhằm tránh làm sai lệch số liệu tài chính hoặc che giấu lỗi hệ thống nguồn, Quality Gate chỉ đóng vai trò **kiểm định và đo lường**.
- **Cơ chế ngắt tự động (Halt Pipeline):**
  - Nếu tất cả luật kiểm tra đạt: Trả về **Exit Code 0** $\rightarrow$ Cho phép tầng Gold tiếp tục tính toán Star Schema.
  - Nếu phát hiện bất kỳ dòng dữ liệu lỗi nào: Trả về **Exit Code 1** $\rightarrow$ Dừng pipeline ngay lập tức, **bảo vệ tầng Gold không bị nhiễm bẩn dữ liệu**.

---

## 2. Các quy tắc kiểm định (Expectations Matrix)

Được định nghĩa tập trung trong `expectations_config.py`:
- **Tầng Silver (9 bảng):**
  - `orders`: Khóa chính `order_id` duy nhất và không Null, `customer_id` không Null, `order_status` phải thuộc tập hợp hợp lệ (`delivered`, `shipped`,...).
  - `order_items`: Khóa ngoại không Null, `price > 0`, `freight_value >= 0`.
  - `order_payments`: `payment_value >= 0`, `payment_installments >= 0`.
  - `order_reviews`: `review_id` duy nhất, `review_score` trong dải từ 1 đến 5.
  - `customers` & `sellers`: Zip code phải đúng định dạng 5 chữ số.
  - `geolocation`: Tọa độ vĩ độ (`-90` đến `90`), kinh độ (`-180` đến `180`).
- **Tầng Gold (6 bảng Star Schema):**
  - Kiểm tra tính duy nhất và không Null của các khóa chính: `dim_customers` (`customer_id`), `dim_products` (`product_id`), `dim_sellers` (`seller_id`), `dim_date` (`date_key`).
  - Fact tables: `fact_orders` (`order_id` unique, `total_payment_value >= 0`), `fact_order_items` (`price > 0`, `total_item_value > 0`).

---

## 3. Hướng dẫn chạy

### Cách 1: Sử dụng file batch tự động (Khuyến nghị trên Windows)

Chạy từ thư mục gốc của dự án:

```powershell
# 1. Kiểm tra toàn bộ các bảng ở tầng Silver (Mặc định)
.\run_auto\run_quality_test.bat

# 2. Kiểm tra riêng 1 bảng cụ thể ở tầng Silver (ví dụ: bảng orders)
.\run_auto\run_quality_test.bat --table orders

# 3. Kiểm tra toàn bộ các bảng ở tầng Gold
.\run_auto\run_quality_test.bat --layer gold

# 4. Kiểm tra toàn diện cả 2 tầng Silver và Gold
.\run_auto\run_quality_test.bat --layer all
```

### Cách 2: Chạy trực tiếp qua Spark-Submit trên Docker

```bash
docker exec spark_master \
  /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf "spark.jars.ivy=/tmp/spark-ivy" \
  --packages "io.delta:delta-spark_2.12:3.1.0,org.apache.hadoop:hadoop-aws:3.3.4" \
  /opt/spark/spark_scripts/quality_tests/04_validate_quality.py --layer silver
```

---

## 4. Cấu trúc thư mục

- `expectations_config.py`: Ma trận cấu hình toàn bộ luật kiểm tra chất lượng của Silver và Gold.
- `04_validate_quality.py`: Script PySpark nạp Delta Table từ MinIO `s3a://lakehouse/`, khởi tạo `SparkDFDataset` của Great Expectations, in báo cáo tổng kết và trả mã thoát (Exit Code).