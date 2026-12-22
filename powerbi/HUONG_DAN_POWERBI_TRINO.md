# Hướng Dẫn Kết Nối Power BI Desktop Với Trino (Olist Data Lakehouse)

Tài liệu hướng dẫn từng bước kết nối **Power BI Desktop** trực tiếp vào tầng **Gold Delta Lake** thông qua **Trino (`trinodb/trino:451`, File Metastore, Native S3 MinIO)** bằng open-source Trino Custom Connector.

> **Kiến trúc truy vấn:** `MinIO (s3://lakehouse/gold/)` → `Trino 451 (delta.gold)` → `Power BI Desktop (Custom Connector)`
>
> **Lưu ý kiến trúc:** Cấu hình `hive.metastore=file` (cùng xác thực Anonymous giới hạn ở `127.0.0.1:8082`) phù hợp cho môi trường đồ án và phát triển cục bộ; không dùng trực tiếp cho môi trường production đa người dùng.

---

## Bước 1: Khởi động Trino & Đồng bộ Gold Catalog

1. Khởi động container `trino` (cổng host `8082` → container `8080`, tránh trùng Airflow `8080` và Spark UI `8081`):

   ```powershell
   docker compose up -d trino
   ```

2. Chờ container `trino` ở trạng thái `healthy` (khoảng 15–30 giây), có thể kiểm tra bằng:

   ```powershell
   docker ps --filter "name=trino"
   ```

3. Đồng bộ 6 bảng Delta tầng Gold và tạo 2 BI View (`vw_fact_orders_bi`, `vw_dq_order_issues`) lên Trino:

   ```powershell
   .\run_auto\sync_trino.bat
   ```

   *(Hoặc kích hoạt Airflow DAG `olist_medallion_lakehouse_pipeline` 7 bước: `start_pipeline` → `ingest_bronze_layer` → `transform_silver_layer` → `quality_gate_silver_layer` → `transform_gold_layer` → `sync_trino_gold_catalog` → `end_pipeline_success`.)*

   Khi chạy thành công, màn hình sẽ in bảng tổng hợp số dòng của đủ **6 bảng + 2 view** trong `delta.gold`.

---

## Bước 2: Tải & Cài đặt Power BI Trino Custom Connector

1. Truy cập repo open-source **`CreativeDataEU/PowerBITrinoConnector`** trên GitHub (mục **Releases**) và tải file connector có đuôi **`.mez`**.
2. Sao chép file `.mez` vào đúng thư mục (tạo thư mục nếu chưa tồn tại):

   ```text
   Documents\Power BI Desktop\Custom Connectors\
   ```

3. Mở **Power BI Desktop** → vào:
   - **File → Options and settings → Options → Security → Data Extensions**
   - Chọn: **`(Not Recommended) Allow any extension to load without validation or warning`**
   - Nhấn **OK**.
4. **Khởi động lại Power BI Desktop** để nhận diện custom connector.

---

## Bước 3: Kết nối tới Trino & Chọn đúng 7 bảng/view

1. Trong Power BI Desktop, chọn **Get Data → More… →** tìm **`Trino`** → nhấn **Connect**.
2. Nhập thông số kết nối:
   - **Server:** `http://localhost:8082`
   - **Catalog:** `delta`
   - **Schema:** `gold`
   - **Authentication:** **Anonymous**
3. Tại cửa sổ **Navigator**, **CHỈ tick đúng 7 bảng/view sau**:
   - `dim_customers`
   - `dim_products`
   - `dim_sellers`
   - `dim_date`
   - `fact_order_items`
   - `vw_fact_orders_bi`
   - `vw_dq_order_issues`

> **Lưu ý quan trọng:** **KHÔNG tick bảng `fact_orders` gốc!** Bảng `fact_orders` chứa cột mảng `ARRAY` (`_dq_issues`) mà Power BI Custom Connector không hỗ trợ hiển thị trực tiếp. Hãy dùng **`vw_fact_orders_bi`** (đã tách sẵn `dq_issues_text` và `dq_issue_count`) và **`vw_dq_order_issues`** (đã `UNNEST` từng mã lỗi DQ theo `order_id`).

4. Nhấn **Load** để nạp dữ liệu vào mô hình (chế độ Import).

---

## Bước 4: Thiết lập Model View (Relationships) tránh vòng lặp Ambiguous Paths

Mở **Model view** và cấu hình chính xác **7 mối quan hệ** (tất cả Cross filter direction mặc định **Single**, trừ khi có nhu cầu đặc biệt):

| Bảng nguồn (One / `1`) | Cột nguồn | Bảng đích (Many / `*`) | Cột đích | Trạng thái | Ghi chú |
| --- | --- | --- | --- | --- | --- |
| `dim_date` | `date_key` | `vw_fact_orders_bi` | `order_purchase_date_key` | **Active** | Trục thời gian chính cho cả đơn hàng & chi tiết đơn hàng |
| `dim_date` | `date_key` | `fact_order_items` | `order_purchase_date_key` | **Inactive** | Tắt Active để tránh vòng lặp (`ambiguous paths`); lọc qua `vw_fact_orders_bi` hoặc dùng `USERELATIONSHIP` |
| `vw_fact_orders_bi` | `order_id` | `fact_order_items` | `order_id` | **Active** | Liên kết cấp đơn ↔ dòng hàng |
| `vw_fact_orders_bi` | `order_id` | `vw_dq_order_issues` | `order_id` | **Active** | Liên kết đơn hàng ↔ mã lỗi DQ đã `UNNEST` |
| `dim_customers` | `customer_id` | `vw_fact_orders_bi` | `customer_id` | **Active** | Phân tích SLA & khách hàng theo bang/thành phố |
| `dim_products` | `product_id` | `fact_order_items` | `product_id` | **Active** | Phân tích doanh thu & rủi ro theo ngành hàng |
| `dim_sellers` | `seller_id` | `fact_order_items` | `seller_id` | **Active** | Phân tích SLA giao trễ theo người bán |

> Vì `dim_date[date_key]` → `vw_fact_orders_bi[order_purchase_date_key]` (Active) và `vw_fact_orders_bi[order_id]` → `fact_order_items[order_id]` (Active), mọi slicer thời gian từ `dim_date` đều lọc tự động sang `fact_order_items` mà không gây vòng lặp.

---

## Bước 5: Bộ công thức DAX chuẩn đối chiếu

Khuyến nghị tạo một bảng rỗng `_Measures` (Home → Enter data) để chứa toàn bộ measure cho gọn gàng. Các con số tham chiếu bên dưới đã được kiểm chứng **sai lệch 0,00 BRL** so với `spark_scripts/05_gold_analytics.py` trên dữ liệu Olist gốc. Các predicate lọc trên cột có gắn slicer đều bọc **`KEEPFILTERS(...)`** để không ghi đè bộ lọc của người dùng.

### 5.1. Nhóm KPI Kinh doanh (Q1 & Q2)

```dax
// Tham chiếu chuẩn: 13.494.400,74 BRL (Format: #,##0.00)
Doanh Thu Thuan =
CALCULATE(
    SUM(fact_order_items[price]),
    KEEPFILTERS(fact_order_items[is_revenue_order] = TRUE())
)
```

```dax
// Tham chiếu chuẩn: 2.241.126,29 BRL (Format: #,##0.00)
Tong Phi Van Chuyen =
CALCULATE(
    SUM(fact_order_items[freight_value]),
    KEEPFILTERS(fact_order_items[is_revenue_order] = TRUE())
)
```

```dax
// Tham chiếu chuẩn: 98.199 đơn (Format: #,##0)
So Don Co Hang =
CALCULATE(
    DISTINCTCOUNT(fact_order_items[order_id]),
    KEEPFILTERS(fact_order_items[is_revenue_order] = TRUE())
)
```

```dax
// Số đơn hàng trên bảng tổng hợp (dùng cho biểu đồ Q4, tránh kéo nhầm So Don Co Hang)
So Don Hang =
COUNTROWS(vw_fact_orders_bi)
```

```dax
// Tham chiếu chuẩn: 137,42 BRL (Format: #,##0.00)
AOV =
DIVIDE([Doanh Thu Thuan], [So Don Co Hang], 0)
```

```dax
// Tỷ lệ phí vận chuyển trên doanh thu thuần (Format: 0.00%)
Ty Le Phi Ship (%) =
DIVIDE([Tong Phi Van Chuyen], [Doanh Thu Thuan], 0)
```

*(Khi vẽ biểu đồ theo tháng từ `dim_date` ở Q1 và Q6, đặt filter `dim_date[date_key] <> -1` để loại dòng Unknown.)*

### 5.2. Nhóm KPI Vận hành Giao hàng & Đánh giá (Trang 2)

```dax
// Tham chiếu chuẩn: 94.807 đơn (Format: #,##0)
Don Giao Da Xac Minh =
CALCULATE(
    COUNTROWS(vw_fact_orders_bi),
    KEEPFILTERS(vw_fact_orders_bi[order_status] = "delivered"),
    KEEPFILTERS(vw_fact_orders_bi[_dq_is_verified] = TRUE()),
    NOT ISBLANK(vw_fact_orders_bi[is_delayed])
)
```

```dax
// Tham chiếu chuẩn: 93,15% (Format: 0.00%)
Ty Le Giao Dung Han SLA (%) =
DIVIDE(
    CALCULATE(
        COUNTROWS(vw_fact_orders_bi),
        KEEPFILTERS(vw_fact_orders_bi[order_status] = "delivered"),
        KEEPFILTERS(vw_fact_orders_bi[_dq_is_verified] = TRUE()),
        KEEPFILTERS(vw_fact_orders_bi[is_delayed] = FALSE())
    ),
    [Don Giao Da Xac Minh],
    0
)
```

```dax
// Tham chiếu chuẩn: ~12,6 ngày (Format: 0.0)
Thoi Gian Giao TB (Ngay) =
CALCULATE(
    AVERAGE(vw_fact_orders_bi[delivery_actual_duration_days]),
    KEEPFILTERS(vw_fact_orders_bi[order_status] = "delivered"),
    KEEPFILTERS(vw_fact_orders_bi[_dq_is_verified] = TRUE()),
    NOT ISBLANK(vw_fact_orders_bi[delivery_actual_duration_days])
)
```

```dax
// Tham chiếu chuẩn: 4,09 (Format: 0.00)
// Ghi chú: tính trên TẤT CẢ đơn có review_score ở vw_fact_orders_bi
Diem Review TB =
AVERAGE(vw_fact_orders_bi[review_score])
```

### 5.3. Các Calculated Column hỗ trợ hiển thị rõ ràng

1. **Trên bảng `vw_fact_orders_bi` → New column (`Nhom Ngay Tre`):**

```dax
Nhom Ngay Tre =
VAR d = vw_fact_orders_bi[delivery_delay_days]
RETURN
    SWITCH(
        TRUE(),
        ISBLANK(d), BLANK(),
        d < 0, "1. Giao sớm (< 0 ngày)",
        d = 0, "2. Đúng hạn (0 ngày)",
        d <= 3, "3. Trễ 1–3 ngày",
        d <= 7, "4. Trễ 4–7 ngày",
        d <= 14, "5. Trễ 8–14 ngày",
        "6. Trễ > 14 ngày"
    )
```

*(Tiền tố `1.` → `6.` giúp trục biểu đồ tự sắp xếp đúng thứ tự từ giao sớm đến trễ > 14 ngày.)*

2. **Trên bảng `dim_date` → New column (`Thang Nam`):**

```dax
Thang Nam =
IF(
    dim_date[date_key] = -1,
    BLANK(),
    FORMAT(dim_date[full_date], "YYYY-MM")
)
```

3. **Trên bảng `dim_customers` → New column (`Ten Bang` — hiển thị đầy đủ 27 bang Brazil thay vì mã 2 chữ):**

```dax
Ten Bang =
SWITCH(
    dim_customers[customer_state],
    "AC", "Acre (AC)", "AL", "Alagoas (AL)", "AP", "Amapá (AP)",
    "AM", "Amazonas (AM)", "BA", "Bahia (BA)", "CE", "Ceará (CE)",
    "DF", "Distrito Federal (DF)", "ES", "Espírito Santo (ES)", "GO", "Goiás (GO)",
    "MA", "Maranhão (MA)", "MT", "Mato Grosso (MT)", "MS", "Mato Grosso do Sul (MS)",
    "MG", "Minas Gerais (MG)", "PA", "Pará (PA)", "PB", "Paraíba (PB)",
    "PR", "Paraná (PR)", "PE", "Pernambuco (PE)", "PI", "Piauí (PI)",
    "RJ", "Rio de Janeiro (RJ)", "RN", "Rio Grande do Norte (RN)", "RS", "Rio Grande do Sul (RS)",
    "RO", "Rondônia (RO)", "RR", "Roraima (RR)", "SC", "Santa Catarina (SC)",
    "SP", "São Paulo (SP)", "SE", "Sergipe (SE)", "TO", "Tocantins (TO)",
    dim_customers[customer_state]
)
```

*(Có thể tạo tương tự cột `Ten Bang Seller` trên bảng `dim_sellers` bằng cách đổi `dim_customers[customer_state]` thành `dim_sellers[seller_state]`.)*

### 5.4. Nhóm Measure cho Top Người bán Giao trễ (đo ở cấp đơn hàng)

Tất cả measure dùng **`DISTINCTCOUNT(fact_order_items[order_id])`** để chống fan-out khi một đơn có nhiều sản phẩm từ cùng seller:

```dax
// Số đơn giao đã xác minh (cấp đơn hàng) của từng seller
Don Giao Seller =
CALCULATE(
    DISTINCTCOUNT(fact_order_items[order_id]),
    KEEPFILTERS(vw_fact_orders_bi[order_status] = "delivered"),
    KEEPFILTERS(vw_fact_orders_bi[_dq_is_verified] = TRUE()),
    NOT ISBLANK(vw_fact_orders_bi[is_delayed])
)
```

```dax
// Số đơn giao trễ đã xác minh (cấp đơn hàng) của từng seller
Don Tre Seller =
CALCULATE(
    DISTINCTCOUNT(fact_order_items[order_id]),
    KEEPFILTERS(vw_fact_orders_bi[order_status] = "delivered"),
    KEEPFILTERS(vw_fact_orders_bi[_dq_is_verified] = TRUE()),
    KEEPFILTERS(vw_fact_orders_bi[is_delayed] = TRUE())
)
```

```dax
// Chỉ tính tỷ lệ trễ cho seller có >= 30 đơn giao đã xác minh (Format: 0.00%)
Ty Le Tre Seller (%) =
IF(
    [Don Giao Seller] >= 30,
    DIVIDE([Don Tre Seller], [Don Giao Seller], 0),
    BLANK()
)
```

> **Ghi chú:** Các chỉ số trên được **đo ở cấp đơn hàng** (một đơn giao trễ của seller có 3 sản phẩm vẫn chỉ tính là 1 đơn trễ). Trong bảng Top 10 Seller giao trễ, thêm bộ lọc **`Don Giao Seller >= 30`** và sắp xếp giảm dần theo **`Ty Le Tre Seller (%)`**.

---

## Bước 6: Bố cục chuẩn 2 trang Power BI (Phương án A — 7 biểu đồ, dùng đủ 6/6 bảng Gold)

> **Nguyên tắc hiển thị:** Tiền tệ ghi rõ **`R$` (Real Brazil)**, tối đa **4 thẻ KPI/trang**, luôn bật **tiêu đề & thang đo tuyến tính trục X/Y**, có **bộ lọc (Slicer)** rõ ràng, **không đưa DQ Audit** vào Power BI (giám sát DQ đặt riêng trên Grafana).

### Trang 1: Tổng quan Kinh doanh (Sales Overview)

- **Bộ lọc (Slicer — đặt cột trái hoặc thanh trên cùng):**
  - Năm (`dim_date[year]`, lọc `year <> -1`)
  - Bang khách hàng (`dim_customers[Ten Bang]`)
  - Ngành hàng (`dim_products[product_category_name_english]`)
- **4 thẻ KPI Cards:**
  1. **Doanh thu thuần (R\$)** → `Doanh Thu Thuan` *(chuẩn: R\$ 13,49 triệu)*
  2. **Số đơn hàng** → `So Don Co Hang` *(chuẩn: 98.199)*
  3. **Giá trị đơn TB (R\$)** → `AOV` *(chuẩn: R\$ 137,42)*
  4. **Tỷ lệ phí vận chuyển** → `Ty Le Phi Ship (%)` *(chuẩn: 16,61%)*
- **Biểu đồ 1 (Line and clustered column chart):** Xu hướng Doanh thu & Số đơn theo tháng
  - X-axis: `dim_date[Thang Nam]` *(lọc `Thang Nam is not blank`)*
  - Column y-axis: `Doanh Thu Thuan`
  - Line y-axis: `So Don Co Hang`
- **Biểu đồ 2 (Clustered bar chart):** Top 10 Ngành hàng có doanh thu cao nhất
  - Y-axis: `dim_products[product_category_name_english]` *(Top N = 10 theo `Doanh Thu Thuan`)*
  - X-axis: `Doanh Thu Thuan`
  - Tooltips: `Tong Phi Van Chuyen`, `Ty Le Phi Ship (%)`, `So Don Co Hang`
- **Biểu đồ 3 (Clustered bar chart):** Top 10 Bang có doanh thu cao nhất
  - Y-axis: `dim_customers[Ten Bang]` *(Top N = 10 theo `Doanh Thu Thuan`)*
  - X-axis: `Doanh Thu Thuan`
  - Tooltips: `So Don Co Hang`, `AOV`

### Trang 2: Giao hàng, Người bán & Đánh giá (Logistics & Experience)

- **Bộ lọc (Slicer):**
  - Năm (`dim_date[year]`, lọc `year <> -1`)
  - Bang khách hàng (`dim_customers[Ten Bang]`)
- **4 thẻ KPI Cards:**
  1. **Đơn giao đã xác minh** → `Don Giao Da Xac Minh` *(chuẩn: 94.807)*
  2. **Tỷ lệ giao đúng hạn** → `Ty Le Giao Dung Han SLA (%)` *(chuẩn: 93,15%)*
  3. **Thời gian giao TB (ngày)** → `Thoi Gian Giao TB (Ngay)` *(chuẩn: 12,6 ngày)*
  4. **Điểm đánh giá TB** → `Diem Review TB` *(chuẩn: 4,09 / 5)*
- **Biểu đồ 1 (Line and clustered column chart):** Tác động của giao trễ đến điểm đánh giá
  - X-axis: `vw_fact_orders_bi[Nhom Ngay Tre]`
  - Column y-axis: `So Don Hang`
  - Line y-axis: `Diem Review TB` *(chỉnh trục Y phụ từ 0 đến 5)*
  - Visual-level filter: `order_status = "delivered"`, `_dq_is_verified = TRUE`, `Nhom Ngay Tre is not blank`, `review_score is not blank`
- **Biểu đồ 2 (Clustered bar chart):** Tỷ lệ giao đúng hạn theo bang (Top 10 bang nhiều đơn nhất hoặc 10 bang giao đúng hạn thấp nhất)
  - Y-axis: `dim_customers[Ten Bang]` *(Top N = 10 theo `Don Giao Da Xac Minh` để tránh bang ít đơn gây nhiễu)*
  - X-axis: `Ty Le Giao Dung Han SLA (%)`
  - Tooltips: `Don Giao Da Xac Minh`, `Thoi Gian Giao TB (Ngay)`
- **Biểu đồ 3 (Clustered column chart):** Phân bố điểm đánh giá khách hàng (1★ – 5★)
  - X-axis: `vw_fact_orders_bi[review_score]` *(đổi thành Categorical hoặc không Summarize, lọc `review_score is not blank`)*
  - Y-axis: `So Don Hang`
- **Biểu đồ 4 (Table):** Top 10 Người bán (Seller) có tỷ lệ giao trễ cao nhất *(dùng bảng `dim_sellers`)*
  - Columns: `dim_sellers[seller_id]`, `dim_sellers[Ten Bang Seller]` (hoặc `seller_state`), `Don Giao Seller`, `Don Tre Seller`, `Ty Le Tre Seller (%)`
  - Visual-level filter: `Don Giao Seller >= 30`, Top N = 10 theo `Ty Le Tre Seller (%)`
  - Sắp xếp giảm dần theo `Ty Le Tre Seller (%)`

### Mẹo xử lý lỗi thường gặp

1. **Làm mới dữ liệu sau khi chạy Airflow DAG mới:**
   - Trong Power BI Desktop, chỉ cần nhấn **Home → Refresh**. Vì DAG đã có bước `sync_trino_gold_catalog` nên metadata bảng Gold và 2 BI view trên Trino luôn sẵn sàng.
2. **Chạy lại `sync_trino.bat` có gây lỗi `table already exists` không?**
   - **Không.** Script `06_register_trino_gold.py` hoàn toàn **idempotent**: kiểm tra `SHOW TABLES FROM delta.gold` trước, bảng đã có sẽ in `[SKIP]`, còn 2 view luôn dùng `CREATE OR REPLACE VIEW`.
3. **Không thấy connector `Trino` trong Get Data:**
   - Kiểm tra file `.mez` đã nằm đúng trong `Documents\Power BI Desktop\Custom Connectors\`.
   - Đảm bảo đã bật *Allow any extension to load without validation or warning* và **khởi động lại Power BI Desktop**.
4. **Lỗi kiểu dữ liệu cột `ARRAY` khi Load:**
   - Kiểm tra lại Navigator và bỏ chọn `fact_orders` gốc; chỉ giữ `vw_fact_orders_bi` và `vw_dq_order_issues`.
5. **Biểu đồ theo tháng bị xuất hiện dòng trắng hoặc năm `-1`:**
   - Do dòng `Unknown` (`date_key = -1`) theo chuẩn Kimball trong `dim_date`. Luôn đặt filter `dim_date[year] <> -1` (hoặc `Thang Nam is not blank`) cho Slicer và biểu đồ thời gian.
6. **Không kết nối được `http://localhost:8082`:**
   - Kiểm tra container `trino` đang chạy (`docker ps --filter "name=trino"`), xem log bằng `docker logs --tail 50 trino`, và đảm bảo `minio` đang hoạt động (vì File Metastore đọc/ghi trực tiếp tại `s3://lakehouse/trino_metastore`).
