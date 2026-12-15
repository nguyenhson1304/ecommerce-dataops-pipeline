# Spark Scripts (Tầng Bronze / Đồng)

Thư mục `spark_scripts` chứa mã nguồn xử lý dữ liệu của Tầng Bronze (Đồng) trong kiến trúc Medallion Lakehouse:

```text
PostgreSQL Source (olist_db)
       ↓  (JDBC Stream / High Watermark / Anti-Join Deduplication)
Bronze Delta Lake (s3a://lakehouse/bronze/)
```

> **Lưu ý:** Giai đoạn hiện tại tập trung hoàn thiện và chuẩn hóa **Tầng Bronze (Đồng)**. Các tầng Silver và Gold sẽ được phát triển tiếp ở các giai đoạn sau.

---

## 1. Cấu Trúc Thư Mục

```text
spark_scripts/
├── 01_ingest_bronze.py             # Script chính: Nạp dữ liệu tự động từ PostgreSQL vào Bronze Delta Lake
├── check_metadata.py               # Script hỗ trợ: Đọc và kiểm tra nhanh metadata tầng Bronze
├── simulator/
│   └── feed_transactions.py        # Động cơ mô phỏng dòng thời gian giao dịch thực tế
└── README.md                       # Tài liệu hướng dẫn
```

---

## 2. Ingestion Tầng Bronze (`01_ingest_bronze.py`)

Nạp dữ liệu từ PostgreSQL qua JDBC vào MinIO (Delta Lake) bằng cơ chế **High Watermark tự động**, loại bỏ hoàn toàn tham số `batch_id` thủ công:

### Cách chạy:
```bash
# 1. Nạp toàn bộ các bảng (tự động nhận biết nạp lần đầu hay nạp tăng trưởng)
spark-submit ... spark_scripts/01_ingest_bronze.py

# 2. Nạp bảng đơn lẻ
spark-submit ... spark_scripts/01_ingest_bronze.py --table orders

# 3. Chế độ nạp liên tục (Micro-batch Streaming lặp lại mỗi 10 giây)
spark-submit ... spark_scripts/01_ingest_bronze.py --continuous --interval 10
```

---

## 3. Nguyên Lý Vận Hành & Cơ Chế Nạp Dữ Liệu

1. **High Watermark Tự Động (Dòng Chảy Thời Gian):**
   * Đọc mốc `order_purchase_timestamp` mới nhất trong bảng Bronze `orders` trên MinIO.
   * Chỉ kéo các đơn hàng mới hơn mốc này: `WHERE order_purchase_timestamp > '{last_watermark}'`.
2. **Change Gatekeeper (Tiết Kiệm Tài Nguyên):**
   * Trước khi nạp các bảng phụ thuộc, script kiểm tra xem PostgreSQL có đơn hàng mới nào không.
   * Nếu không có đơn mới, script tự dừng ngay lập tức, không sinh file commit rác và tiết kiệm 100% tài nguyên CPU/ổ cứng.
3. **Cơ Chế Khử Trùng Lặp Toàn Diện (Idempotent Anti-Join Protection):**
   * Sử dụng từ điển khóa chính `TABLE_PRIMARY_KEYS` cho toàn bộ các bảng giao dịch và danh mục.
   * Trước khi ghi nối tiếp (Append) vào Delta Lake, Spark đối chiếu trực tiếp với Delta Lake bằng `left_anti` join:
     $$\text{New Records} = \text{Source Records} \setminus \text{Existing Bronze Keys}$$
   * Đảm bảo **chỉ nạp các bản ghi có khóa chính mới**, tuyệt đối không bị nhân đôi dữ liệu dù chạy lại nhiều lần hay sản phẩm/người bán được mua lại ở các đơn sau.
4. **Tối Ưu Bộ Nhớ & Tránh Bẫy Lazy Evaluation:**
   * Áp dụng `.persist(StorageLevel.MEMORY_AND_DISK)` để Spark chỉ đọc từ PostgreSQL đúng 1 lần duy nhất, tránh tình trạng quét lặp lại khi vừa `count()` vừa ghi dữ liệu.
   * Cấu hình JDBC streaming `fetchsize=20000` chống tràn RAM Driver.
   * Kích hoạt Delta Lake `optimizeWrite` và `autoCompact` để tự động gom các file nhỏ khi nạp liên tục.
5. **Siêu Dữ Liệu Kỹ Thuật (Lineage Metadata):**
   * `_ingested_at`: Dấu thời gian chính xác khi bản ghi được nạp vào Lakehouse (UTC).
   * `_source_origin`: Chuỗi định danh nguồn gốc dữ liệu (`postgresql://source_db:5432/olist_db/...`).
   * *(Đã loại bỏ hoàn toàn `_batch_id` để tương thích 100% với luồng streaming thời gian thực)*.

---

## 4. Đặc Thù Nghiệp Vụ & Chiến Lược Nạp Từng Bảng (9 Bảng Olist)

| STT | Bảng Dữ Liệu | Khóa Chính (Primary Key) | Phương Thức Nạp | Chi Tiết Nghiệp Vụ & Trường Hợp Đặc Biệt (Edge Cases) |
|:---:|:---|:---|:---|:---|
| 1 | **`orders`** | `order_id` | **High Watermark Ingestion** | **Bảng điều phối gốc:** Lọc theo `order_purchase_timestamp > last_watermark`.<br>• Có **775 đơn hàng không có sản phẩm** (`order_items`) do hết hàng (`unavailable`: 603 đơn) hoặc bị hủy (`canceled`: 164 đơn).<br>• Có **1 đơn không có thanh toán** và **768 đơn không có đánh giá**.<br>$\implies$ Tầng Silver/Gold cần dùng `LEFT JOIN` để không làm mất các đơn này. |
| 2 | **`order_items`** | `order_id`, `order_item_id` | **Subquery Pushdown + Anti-Join** | **Chi tiết mặt hàng:** Lọc theo `order_id` mới.<br>• `order_item_id` tăng dần tuần tự từ 1 đến 21 cho từng món trong 1 đơn hàng.<br>• Cặp `(order_id, order_item_id)` là duy nhất 100%. |
| 3 | **`order_payments`** | `order_id`, `payment_sequential` | **Subquery Pushdown + Anti-Join** | **Thông tin thanh toán:** Lọc theo `order_id` mới.<br>• `payment_sequential` chạy từ 1 đến 29 (một đơn hàng có thể thanh toán qua nhiều đợt, kết hợp voucher và thẻ tín dụng).<br>• Cặp `(order_id, payment_sequential)` là duy nhất 100%. |
| 4 | **`order_reviews`** | `review_id`, `order_id` | **Subquery Pushdown + Composite Key** | **Đánh giá đơn hàng (Đặc thù N - N):**<br>• **814 trường hợp 1 review gắn với nhiều order:** Do khách mua nhiều đơn cùng lúc, hệ thống Olist gửi 1 link khảo sát và gán chung `review_id` cho tất cả các `order_id` đó.<br>• **547 trường hợp 1 order có nhiều review:** Do khách đánh giá nhiều lần qua các mốc thời gian khác nhau.<br>$\implies$ **Bắt buộc dùng Cặp Khóa Tổ Hợp `(review_id, order_id)`**, không dùng `review_id` đơn lẻ. |
| 5 | **`customers`** | `customer_id` | **Master Data Anti-Join** | **Khách hàng giao dịch:**<br>• `customer_id`: Mã khách hàng duy nhất cho mỗi đơn hàng (99,441 mã duy nhất).<br>• `customer_unique_id`: Mã định danh khách hàng thực tế (chỉ có 96,096 mã) $\implies$ Có **3,345 lượt khách cũ quay lại mua sắm lần 2, lần 3**. Khóa chính là `customer_id`. |
| 6 | **`products`** | `product_id` | **Master Data Anti-Join** | **Danh mục sản phẩm:**<br>• Chỉ nạp các sản phẩm **mới xuất hiện lần đầu** trong hệ thống.<br>• Khi sản phẩm cũ được mua lại ở các đơn sau, cơ chế `left_anti` join tự động loại bỏ để không bị nhân đôi (giữ chuẩn xác 100% số lượng sản phẩm so với PostgreSQL). |
| 7 | **`sellers`** | `seller_id` | **Master Data Anti-Join** | **Danh mục người bán:**<br>• Tương tự `products`, chỉ nạp các đối tác bán hàng mới phát sinh lần đầu.<br>• Ngăn chặn 100% việc nhân bản thông tin người bán khi họ phát sinh đơn hàng mới. |
| 8 | **`geolocation`** | *Không có khóa đơn* | **Khóa nạp bảng tĩnh (Static Skip)** | **Tọa độ địa lý không gian (Spatial Points):**<br>• Gồm 1,000,163 bản ghi nhưng chỉ có 19,015 mã zip code (1 zip code có hàng chục điểm GPS của các ngôi nhà/con đường).<br>• Nạp 1 lần duy nhất lúc khởi tạo hệ thống (Initial Load), tự động bỏ qua 100% ở các lần sau. |
| 9 | **`product_category_translation`** | `product_category_name` | **Khóa nạp bảng tĩnh (Static Skip)** | **Từ điển danh mục (71 dòng):**<br>• Bản dịch danh mục sản phẩm từ tiếng Bồ Đào Nha sang tiếng Anh.<br>• Nạp 1 lần duy nhất lúc khởi tạo hệ thống. |

---

## 5. Công Cụ Kiểm Tra Đối Soát Dữ Liệu (Jupyter Notebook)

Dự án cung cấp sẵn notebook kiểm thử toàn diện tại:
📂 `notebooks/check_bronze_lakehouse.ipynb`

* **Cách sử dụng:** Truy cập Jupyter Lab tại `http://localhost:8888` $\rightarrow$ Mở `work/check_bronze_lakehouse.ipynb` $\rightarrow$ Chọn **Run All**.
* **Kết quả đối soát:** Tự động so khớp số dòng giữa PostgreSQL và Delta Lake, kiểm tra tính duy nhất (Uniqueness) của Khóa chính, và xác nhận 100% không bị trùng lặp dữ liệu.
