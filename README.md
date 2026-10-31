# XÂY DỰNG DATA LAKEHOUSE HỖ TRỢ KIỂM THỬ CHẤT LƯỢNG VÀ GIÁM SÁT VẬN HÀNH TRONG THƯƠNG MẠI ĐIỆN TỬ
### Brazilian E-Commerce (Olist) Data Lakehouse — DataOps Engineering & Observability Platform

[![Standard: ISO/IEC 25012](https://img.shields.io/badge/Standard-ISO%2FIEC%2025012-blue.svg)](https://www.iso.org/standard/35736.html)
[![Architecture: Medallion Lakehouse](https://img.shields.io/badge/Architecture-Medallion%20Lakehouse-orange.svg)](#2-kien-truc-he-thong-medallion-dataops-lakehouse)
[![Storage: Apache Delta Lake](https://img.shields.io/badge/Storage-Apache%20Delta%20Lake%203.1.0-blueviolet.svg)](https://delta.io/)
[![Orchestration: Apache Airflow](https://img.shields.io/badge/Orchestrator-Apache%20Airflow%202.8.1-017CEE.svg)](https://airflow.apache.org/)
[![Observability: Prometheus + Grafana](https://img.shields.io/badge/Monitoring-Prometheus%20%7C%20Grafana-F46800.svg)](#6-he-thong-quan-sat-van-hanh-observability-sre)

---

## 1. TỔNG QUAN ĐỀ TÀI & LỘ TRÌNH PHÁT TRIỂN (EXECUTIVE SUMMARY & ROADMAP)

Đề tài hiện thực hóa một nền tảng **Data Lakehouse hiện đại theo phương pháp luận DataOps**, giải quyết triệt để các thách thức về **kiểm thử chất lượng tự động**, **bảo toàn tính toàn vẹn dữ liệu** và **giám sát vận hành thời gian thực** trong môi trường Thương mại Điện tử.

Hệ thống được phát triển trên tập dữ liệu Thương mại Điện tử thực tế của Brazil (**Olist E-Commerce Dataset**) bao gồm hơn 100.000 đơn hàng thực tế từ năm 2016 đến 2018 với 9 thực thể quan hệ phức tạp.

### 1.1. Hiện Trạng Nhánh Hiện Tại & Lộ Trình Phát Triển (Project Roadmap)

| Giai Đoạn | Tầng / Hạng Mục | Trạng Thái | Mô Tả & Hướng Phát Triển |
|:---|:---|:---:|:---|
| **Phase 1** | **Tầng Bronze (Đồng) & Simulator** | **HOÀN THÀNH ✅** | - Tự động hóa Ingestion bằng **High Watermark** (`order_purchase_timestamp`).<br>- Loại bỏ tham số batch cứng nhắc; tích hợp **Change Gatekeeper** dừng khi không có dữ liệu mới.<br>- Bộ mô phỏng phát sinh giao dịch độc lập `feed_data.bat` (hỗ trợ stream continuous).<br>- Tối ưu bộ nhớ, đẩy nhanh tốc độ JDBC, bỏ qua nạp lặp bảng tĩnh. |
| **Phase 2** | **Quality Gate & Tầng Silver** | *Hướng phát triển 🚀* | - Tái cấu trúc Cổng kiểm soát chất lượng `dq_evaluator.py` (10 quy tắc ISO/IEC 25012) tích hợp kiểm định trên luồng dữ liệu mới từ Bronze.<br>- Triển khai chuẩn hóa và Idempotent `MERGE INTO` tại `02_transform_silver.py`. |
| **Phase 3** | **Reconciliation & Tầng Gold** | *Hướng phát triển 🚀* | - Tái cấu trúc Star Schema Fact/Dim tại `03_transform_gold.py`.<br>- Động cơ đối soát liên tầng toán học và tài chính tại `reconcile.py` kèm Fail-Fast Gating. |
| **Phase 4** | **Orchestration & Observability** | *Hướng phát triển 🚀* | - Tự động hóa toàn chu trình bằng Apache Airflow DAG (`olist_pipeline_dag.py`).<br>- Trực quan hóa telemetry trên Prometheus & Grafana Dashboard 4 panels. |

### 1.2. Các Trụ Cột Đột Phá Cốt Lõi:
1. **Kiến Trúc Huy Chương (Medallion Lakehouse):** Phân tầng rạch ròi Bronze (Raw Append) $\rightarrow$ Silver (Cleaned & Idempotent Upsert) $\rightarrow$ Gold (Dimensional Star Schema) trên nền tảng **Apache Spark 3.5.1**, **Delta Lake 3.1.0** và **MinIO S3 Object Storage**.
2. **Cổng Kiểm Định Chất Lượng Tiêu Chuẩn Quốc Tế (Quality Gate):** Áp dụng chuẩn **ISO/IEC 25012** (Completeness, Uniqueness, Accuracy, Consistency, Referential Integrity) với **10 DQ Rules** bắt buộc.
3. **Mô Hình Cách Ly Bảo Toàn (Databricks Quarantine Pattern):** Dữ liệu vi phạm không bị xóa bỏ mà được tự động chuyển vào vùng `quarantine` kèm siêu dữ liệu chẩn đoán nguyên nhân lỗi, bảo vệ tầng Silver luôn tinh khiết 100%.
4. **Động Cơ Đối Soát Liên Tầng Khép Kín (Data Reconciliation):** Định luật bảo toàn toán học $\text{Count(Bronze)} \equiv \text{Count(Silver)} + \text{Count(Quarantine)}$ và kiểm soát độ lệch tài chính thanh toán $|\Delta| \le 0.01\%$ kèm cơ chế dừng khẩn cấp **Fail-Fast Gating**.
5. **Khả Năng Chống Chịu Sự Cố (Chaos Engineering & Resilience):** Bộ 4 bài test kịch bản hỗn loạn chứng minh pipeline an toàn trước đứt gãy kết nối, nạp lặp idempotent, và can thiệp trái phép.
6. **Hệ Thống Giám Sát Vận Hành SRE (Observability Stack):** Tự động thu thập telemetry qua **Prometheus Pushgateway :9091**, lưu trữ tại **Prometheus :9090** và trực quan hóa qua **Grafana Dashboard :3000** với 4 panel vận hành cốt lõi.

---

## 2. KIẾN TRÚC HỆ THỐNG (MEDALLION DATAOPS LAKEHOUSE)

```mermaid
flowchart TD
    subgraph S1["NGUỒN DỮ LIỆU & MÔ PHỎNG (Source & Replay)"]
        PG["PostgreSQL OLTP: source_db (Port 5433)"]
        SIM["Transaction Feeder: feed_data.bat / feed_transactions.py
        Mô phỏng phát sinh đơn hàng thực tế (Daily / Stream)"]
        PG --> SIM
    end

    subgraph S2["TẦNG BRONZE (Raw Ingestion - ĐÃ HOÀN THÀNH)"]
        BRONZE[("Delta Bronze: s3a://lakehouse/bronze/
        High Watermark Ingestion (Append-Only)
        Metadata: _ingested_at, _source_origin")]
    end

    subgraph S3["CỔNG KIỂM SOÁT CHẤT LƯỢNG (Quality Gate - HƯỚNG PHÁT TRIỂN)"]
        QG{"Data Quality Gate (dq_evaluator.py)
        ISO/IEC 25012: DQ-01 -> DQ-10"}
        VALID["Staging Valid: s3a://lakehouse/staging_valid/"]
        QUAR[("Quarantine: s3a://lakehouse/quarantine/
        Diagnostic: _rule_id, _rejection_reason")]
        DQ_LOG[("Audit Log: s3a://lakehouse/audit/dq_run_log")]
    end

    subgraph S4["TẦNG SILVER (Cleansed & Upsert - HƯỚNG PHÁT TRIỂN)"]
        SILVER[("Delta Silver: s3a://lakehouse/silver/
        Idempotent MERGE INTO on Primary Keys
        Type Casting, Trim, Zip Code 5-digit lpad")]
    end

    subgraph S5["ĐỘNG CƠ ĐỐI SOÁT LIÊN TẦNG (Reconciliation - HƯỚNG PHÁT TRIỂN)"]
        RECON{"Reconciliation Engine (reconcile.py)
        Assert: Count(Bronze) == Count(Silver) + Count(Quarantine)
        Assert: |Δ Financial Payment| <= 0.01%"}
        RECON_LOG[("Audit Log: s3a://lakehouse/audit/recon_log")]
    end

    subgraph S6["TẦNG GOLD (Star Schema Serving - HƯỚNG PHÁT TRIỂN)"]
        GOLD[("Delta Gold: s3a://lakehouse/gold/
        Dimensions: dim_customers, dim_products, dim_sellers, dim_date
        Facts: fact_orders, fact_order_items")]
    end

    subgraph S7["ĐIỀU PHỐI & GIÁM SÁT VẬN HÀNH (Orchestration & SRE - HƯỚNG PHÁT TRIỂN)"]
        AIRFLOW["Apache Airflow DAG: olist_pipeline_dag.py (Port 8080)"]
        PUSHGW["Prometheus Pushgateway (Port 9091)"]
        PROM["Prometheus TSDB (Port 9090)"]
        GRAFANA["Grafana Dashboard (Port 3000): pipeline_ops.json"]
    end

    SIM -->|High Watermark Ingestion| BRONZE
    BRONZE --> QG
    QG -->|Valid Records| VALID
    QG -->|Violating Records| QUAR
    QG -.->|Audit Trail| DQ_LOG
    VALID --> SILVER
    SILVER --> RECON
    BRONZE -.->|Audit Check| RECON
    QUAR -.->|Audit Check| RECON
    RECON -.->|Audit Trail| RECON_LOG
    RECON -->|Reconciled PASS| GOLD
    RECON -->|Mismatch FAIL| FAIL_FAST["FAIL-FAST ABORT (Exit Code 1)"]
    
    AIRFLOW -.->|Automates| SIM
    QG -.->|Metrics| PUSHGW
    RECON -.->|Metrics| PUSHGW
    PUSHGW --> PROM
    PROM --> GRAFANA
```

---

## 3. DANH MỤC THỰC THỂ DỮ LIỆU & QUY ƯỚC KHÓA CHÍNH (DATA CATALOG)

Dự án xử lý trọn vẹn 9 thực thể dữ liệu nghiệp vụ của sàn Thương mại Điện tử Olist:

| STT | Tên Bảng (Table) | Khóa Chính (Primary Key) | Tầng Bronze (Hiện tại) | Tầng Silver (Mục tiêu) | Tầng Gold (Mục tiêu) |
|:---:|:---|:---|:---|:---:|:---:|
| 1 | `orders` | `order_id` | **Watermark Ingestion:** Kéo đơn mới theo purchase timestamp | MERGE INTO | `fact_orders` |
| 2 | `order_items` | `order_id`, `order_item_id` | **Subquery Pushdown:** Kéo items theo đơn mới | MERGE INTO | `fact_order_items` |
| 3 | `customers` | `customer_id` | **Master Data Append:** Kéo khách hàng mới phát sinh | MERGE INTO | `dim_customers` |
| 4 | `products` | `product_id` | **Master Data Append:** Kéo sản phẩm mới phát sinh | MERGE INTO | `dim_products` |
| 5 | `sellers` | `seller_id` | **Master Data Append:** Kéo người bán mới phát sinh | MERGE INTO | `dim_sellers` |
| 6 | `geolocation` | `geolocation_zip_code_prefix` | **Static Table:** Nạp 1 lần ban đầu, bỏ qua các lần sau | MERGE INTO | Spatial Lookup |
| 7 | `order_payments`| `order_id`, `payment_sequential`| **Subquery Pushdown:** Kéo thanh toán theo đơn mới | MERGE INTO | Đối soát tài chính |
| 8 | `order_reviews` | `review_id` | **Subquery Pushdown:** Kéo đánh giá theo đơn mới | MERGE INTO | Satisfaction Score |
| 9 | `product_category_translation` | `product_category_name` | **Static Table:** Nạp 1 lần ban đầu, bỏ qua các lần sau | MERGE INTO | Category Dim |

---

## 4. BỘ HỢP ĐỒNG CHẤT LƯỢNG ISO/IEC 25012 (DATA QUALITY CONTRACT - ROADMAP)

Cổng kiểm soát chất lượng (`spark_scripts/quality/dq_evaluator.py`) kiểm định từng dòng dữ liệu Bronze theo **10 quy tắc chất lượng nghiêm ngặt** được định nghĩa tại `docs/data_quality_contract.md`:

| Mã Rule | Tên Quy Tắc | Chiều Chất Lượng ISO/IEC 25012 | Mức Độ Nghiêm Trọng | Hành Động Xử Lý Khi Vi Phạm |
|:---:|:---|:---:|:---:|:---|
| **DQ-01** | Mandatory Primary Key Null Check | Completeness | CRITICAL | Cách ly lập tức vào Quarantine; cấm xuất hiện tại Clean |
| **DQ-02** | Primary Key Uniqueness Check | Uniqueness | CRITICAL | Bản ghi đầu tiên giữ lại Clean, các bản ghi trùng lặp sau cách ly |
| **DQ-03** | Positive Monetary Amounts | Accuracy | HIGH | `price`, `freight_value`, `payment_value` âm bị cách ly |
| **DQ-04** | Valid Review Score Range | Accuracy | HIGH | `review_score` ngoài khoảng $[1, 5]$ bị cách ly |
| **DQ-05** | Timestamp Chronological Ordering | Consistency | MEDIUM | `purchase_timestamp <= approved_at <= delivered_date` |
| **DQ-06** | Valid Payment Type Enumeration | Accuracy | MEDIUM | Chỉ chấp nhận: `credit_card`, `debit_card`, `boleto`, `voucher`, `not_defined` |
| **DQ-07** | Brazilian Postal Code Format | Format Consistency | LOW | Zip code prefix phải hợp lệ 5 chữ số |
| **DQ-08** | Referential Integrity: Orders $\rightarrow$ Customers | Referential Integrity | CRITICAL | `customer_id` trong `orders` phải tồn tại trong `customers` |
| **DQ-09** | Referential Integrity: Items $\rightarrow$ Orders | Referential Integrity | CRITICAL | `order_id` trong `order_items` phải tồn tại trong `orders` |
| **DQ-10** | Delivery Delay Sanity Boundary | Plausibility | LOW | Thời gian trễ giao hàng không vượt quá 180 ngày |

---

## 5. ĐỘNG CƠ ĐỐI SOÁT LIÊN TẦNG (DATA RECONCILIATION ENGINE - ROADMAP)

Được hiện thực hóa tại `spark_scripts/reconciliation/reconcile.py`, động cơ này là chốt chặn an toàn quyết định trước khi nạp vào Gold Data Warehouse:

### 5.1. Định Luật Bảo Toàn Số Lượng Bản Ghi (Row Count Invariant)
$$\forall \text{table} \in \mathcal{T}, \quad \text{Count}(\text{Bronze}) \equiv \text{Count}(\text{Silver}) + \text{Count}(\text{Quarantine})$$

### 5.2. Định Luật Cân Đối Tài Chính (Financial Payment Invariant)
$$|\Delta_{\text{payment}}| = \frac{\left| \sum \text{payment\_value}(\text{Bronze}) - \left[ \sum \text{payment\_value}(\text{Silver}) + \sum \text{payment\_value}(\text{Quarantine}) \right] \right|}{\sum \text{payment\_value}(\text{Bronze})} \le 0.01\%$$

---

## 6. HỆ THỐNG QUAN SÁT VẬN HÀNH (OBSERVABILITY & SRE - ROADMAP)

Hệ thống cung cấp khả năng quan sát toàn diện theo tiêu chuẩn SRE (Site Reliability Engineering):

```text
┌──────────────────────┐        HTTP POST        ┌───────────────────────────┐
│  Spark DataOps Jobs  │ ──────────────────────► │ Pushgateway (:9091)       │
│  (DQ & Recon Scripts)│ (metrics_pusher.py)     │ (job=lakehouse_pipeline)  │
└──────────────────────┘                         └─────────────┬─────────────┘
                                                               │ Scrape :9091
                                                               ▼
┌──────────────────────┐       PromQL Queries    ┌───────────────────────────┐
│ Grafana Dashboard    │ ◄────────────────────── │ Prometheus TSDB Server    │
│ (:3000, pipeline_ops)│                         │ (:9090)                   │
└──────────────────────┘                         └───────────────────────────┘
```

---

## 7. CẤU TRÚC THƯ MỤC DỰ ÁN (PROJECT REPOSITORY LAYOUT)

```text
ecommerce-dataops-pipeline/
├── config/
│   ├── grafana/                               # Cấu hình Dashboards & Datasources Grafana
│   ├── postgres_source/
│   │   ├── init.sql                           # DDL 9 bảng Olist
│   │   └── setup_simulator.sql                # DDL bảng tracking simulation_state
│   └── prometheus.yml                         # Cấu hình scrape Prometheus
├── dags/
│   └── olist_pipeline_dag.py                  # Airflow DAG điều phối chu trình DataOps (Roadmap)
├── docs/
│   ├── academic_defense_proofs.md             # Bộ 5 minh chứng vận hành phục vụ bảo vệ đồ án
│   ├── data_quality_contract.md               # Đặc tả hợp đồng chất lượng 10 rule ISO/IEC 25012
│   └── incident_runbook.md                    # Sổ tay xử lý sự cố vận hành SEV-1 -> SEV-4
├── run_auto/
│   ├── README.md                              # Hướng dẫn chi tiết bộ script tự động hóa
│   ├── feed_data.bat                          # Bơm giao dịch mô phỏng theo dòng thời gian thực tế
│   └── run_bronze.bat                         # Ingestion tự động vào Bronze Delta Lake
├── spark_scripts/
│   ├── 01_ingest_bronze.py                    # Script Ingest Bronze Delta (High Watermark)
│   ├── 02_transform_silver.py                 # Chuẩn hóa & Idempotent MERGE INTO Silver (Roadmap)
│   ├── 03_transform_gold.py                   # Xây dựng Dimensional Star Schema Gold (Roadmap)
│   ├── check_metadata.py                      # Công cụ kiểm tra metadata tầng Bronze
│   ├── quality/                               # Động cơ Quality Gate & cách ly Quarantine (Roadmap)
│   ├── reconciliation/                        # Động cơ đối soát liên tầng (Roadmap)
│   ├── simulator/
│   │   └── feed_transactions.py               # Động cơ bơm giao dịch mô phỏng
│   └── utils/
│       └── metrics_pusher.py                  # Module xuất telemetry Prometheus
├── docker-compose.yml                         # Cụm dịch vụ Docker (Spark, MinIO, DB, Airflow, Prom, Grafana)
└── README.md                                  # Tài liệu tổng quan dự án
```

---

## 8. HƯỚNG DẪN KHỞI CHẠY TẦNG BRONZE (QUICKSTART GUIDE)

### Bước 1: Khởi động các cụm dịch vụ hạ tầng Docker
```powershell
docker compose up -d source_db minio_s3 spark_master spark_worker
```
*Kiểm tra trạng thái các container:*
```powershell
docker compose ps
```

### Bước 2: Bơm dữ liệu mô phỏng vào PostgreSQL
```powershell
# Nạp dữ liệu 1 ngày tiếp theo (Mặc định)
.\run_auto\feed_data.bat

# Hoặc nạp 50 đơn hàng tiếp theo
.\run_auto\feed_data.bat --count 50

# Hoặc phát dòng dữ liệu liên tục theo dòng thời gian (Ctrl + C để ngắt)
.\run_auto\feed_data.bat --stream
```

### Bước 3: Đồng bộ dữ liệu sang Bronze Delta Lake
```powershell
# Chạy đồng bộ tăng trưởng 1 lần
.\run_auto\run_bronze.bat

# Hoặc bật chế độ lắng nghe liên tục (quét mỗi 5 giây)
.\run_auto\run_bronze.bat --continuous --interval 5 --no-pause
```

### Bước 4: Truy cập các cổng giao diện vận hành
| Giao Diện Quản Trị | Địa Chỉ Truy Cập | Tài Khoản / Mật Khẩu | Mục Đích Quan Sát |
|:---|:---|:---|:---|
| **MinIO Object Storage** | `http://localhost:9001` | `admin` / `password123` | Quản trị bucket `lakehouse` (`bronze/`) |
| **Spark Master UI** | `http://localhost:8081` | Không yêu cầu | Giám sát trạng thái cụm Spark Jobs và Worker |
| **PostgreSQL Database** | `localhost:5433` (olist_db) | `admin` / `admin` | Cơ sở dữ liệu nguồn OLTP |
| **Grafana Dashboard** *(Roadmap)* | `http://localhost:3000` | `admin` / `admin` | Giám sát Throughput, DQ Pass Rate %, Recon Balance |
| **Prometheus Server** *(Roadmap)* | `http://localhost:9090` | Không yêu cầu | Tra cứu PromQL và scrape targets |
| **Apache Airflow** *(Roadmap)* | `http://localhost:8080` | `airflow` / `airflow` | Điều phối DAG pipeline tự động |

---

## 9. TÀI LIỆU THAM KHẢO & LIÊN KẾT LIÊN QUAN
- **Đặc tả Cổng Chất Lượng ISO/IEC 25012:** [`docs/data_quality_contract.md`](docs/data_quality_contract.md)
- **Sổ Tay Xử Lý Sự Cố Vận Hành SRE:** [`docs/incident_runbook.md`](docs/incident_runbook.md)
- **Hướng Dẫn Bộ Script Tự Động Hóa:** [`run_auto/README.md`](run_auto/README.md)
- **Hướng Dẫn Spark Scripts:** [`spark_scripts/README.md`](spark_scripts/README.md)
