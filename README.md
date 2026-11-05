# XÂY DỰNG DATA LAKEHOUSE HỖ TRỢ KIỂM THỬ CHẤT LƯỢNG VÀ GIÁM SÁT VẬN HÀNH TRONG THƯƠNG MẠI ĐIỆN TỬ
### Brazilian E-Commerce (Olist) Data Lakehouse — DataOps Engineering & Observability Platform

[![Standard: ISO/IEC 25012](https://img.shields.io/badge/Standard-ISO%2FIEC%2025012-blue.svg)](https://www.iso.org/standard/35736.html)
[![Architecture: Medallion Lakehouse](https://img.shields.io/badge/Architecture-Medallion%20Lakehouse-orange.svg)](#2-kien-truc-he-thong-medallion-dataops-lakehouse)
[![Storage: Apache Delta Lake](https://img.shields.io/badge/Storage-Apache%20Delta%20Lake%203.1.0-blueviolet.svg)](https://delta.io/)
[![Quality Gate: Great Expectations](https://img.shields.io/badge/Quality%20Gate-Great%20Expectations-green.svg)](spark_scripts/quality_tests/README.md)
[![Dimensional: Ralph Kimball](https://img.shields.io/badge/Schema-Kimball%20Star%20Schema-yellow.svg)](#2-kien-truc-he-thong-medallion-dataops-lakehouse)

---

## 1. TỔNG QUAN ĐỀ TÀI & LỘ TRÌNH PHÁT TRIỂN (EXECUTIVE SUMMARY & ROADMAP)

Đề tài hiện thực hóa một nền tảng **Data Lakehouse hiện đại theo phương pháp luận DataOps**, giải quyết triệt để các thách thức về **kiểm thử chất lượng tự động**, **bảo toàn tính toàn vẹn dữ liệu** và **giám sát vận hành thời gian thực** trong môi trường Thương mại điện tử.

Hệ thống được phát triển trên tập dữ liệu Thương mại điện tử thực tế của Brazil (**Olist E-Commerce Dataset**) bao gồm hơn 100.000 đơn hàng thực tế từ năm 2016 đến 2018 với 9 thực thể quan hệ phức tạp.

### 1.1. Hiện Trạng Nhánh Hiện Tại & Lộ Trình Phát Triển (Project Roadmap)

| Giai Đoạn | Tầng / Hạng Mục | Trạng Thái | Mô Tả & Kết Quả Đạt Được |
|:---|:---|:---:|:---|
| **Phase 1** | **Tầng Bronze (Đồng) & Simulator** | **HOÀN THÀNH ✅** | - Tự động hóa Ingestion bằng **High Watermark** (`order_purchase_timestamp`).<br>- Loại bỏ tham số batch cứng nhắc; tích hợp **Change Gatekeeper** dừng khi không có dữ liệu mới.<br>- Bộ mô phỏng phát sinh giao dịch độc lập `feed_data.bat` (hỗ trợ stream continuous và Chaos Fault Injection). |
| **Phase 2** | **Tầng Silver & Data Quality Gate** | **HOÀN THÀNH ✅** | - Chuẩn hóa kiểu dữ liệu, làm sạch và khử trùng lặp Idempotent `MERGE INTO` tại `02_transform_silver.py`.<br>- Tích hợp **Data Quality Gate (Great Expectations)** tại `04_validate_quality.py` kiểm định 9 bảng Silver theo chuẩn DAMA-DMBOK với cơ chế ngắt pipeline tự động (Fail-Fast Circuit Breaker). |
| **Phase 3** | **Tầng Gold (Star Schema Kimball)** | **HOÀN THÀNH ✅** | - Xây dựng mô hình Star Schema 6 bảng (4 Dim + 2 Fact) tại `03_transform_gold.py`.<br>- Ứng dụng **Centroid Geolocation** triệt tiêu lỗi bùng nổ dữ liệu (Fan-out).<br>- Tối ưu bộ nhớ Spark DAG (`persist` / `unpersist` trong `try...finally`), chuẩn hóa `dim_date` (2016–2018) và khử Null FK bằng dòng mặc định `-1` (Kimball). |
| **Phase 4** | **Điều Phối Airflow & Giám Sát SRE** | *Hướng phát triển 🚀* | - Tự động hóa toàn chu trình bằng Apache Airflow DAG (`olist_pipeline_dag.py`).<br>- Trực quan hóa telemetry trên Prometheus & Grafana Dashboard 4 panels. |

---

## 2. KIẾN TRÚC HỆ THỐNG (MEDALLION DATAOPS LAKEHOUSE)

```mermaid
flowchart TD
    subgraph S1["NGUỒN DỮ LIỆU & MÔ PHỎNG (Source & Replay)"]
        PG["PostgreSQL OLTP: source_db (Port 5433)"]
        SIM["Transaction Feeder & Chaos: feed_data.bat
        Mô phỏng đơn hàng & Tiêm lỗi kiểm thử"]
        PG --> SIM
    end

    subgraph S2["TẦNG BRONZE (Raw Ingestion)"]
        BRONZE[("Delta Bronze: s3a://lakehouse/bronze/
        High Watermark Ingestion (Append-Only)
        Metadata: _ingested_at, _source_origin")]
    end

    subgraph S3["TẦNG SILVER (Cleansed & Quality Gate)"]
        SILVER[("Delta Silver: s3a://lakehouse/silver/
        Idempotent MERGE INTO on Primary Keys
        Type Casting, Trim, Zip Code 5-digit lpad")]
        QG{"Data Quality Gate (Great Expectations)
        expectations_config.py
        Fail-Fast Circuit Breaker"}
    end

    subgraph S4["TẦNG GOLD (Star Schema Serving)"]
        GOLD[("Delta Gold: s3a://lakehouse/gold/
        Dimensions: dim_customers, dim_products, dim_sellers, dim_date
        Facts: fact_orders, fact_order_items")]
    end

    subgraph S5["ĐIỀU PHỐI & GIÁM SÁT (Orchestration & SRE)"]
        AIRFLOW["Apache Airflow DAG (Port 8080)"]
        PROM["Prometheus TSDB (Port 9090)"]
        GRAFANA["Grafana Dashboard (Port 3000)"]
    end

    SIM -->|High Watermark Ingestion| BRONZE
    BRONZE -->|02_transform_silver.py| SILVER
    SILVER -->|04_validate_quality.py| QG
    QG -->|PASS - Exit 0| GOLD
    QG -->|FAIL - Exit 1| HALT["DỪNG PIPELINE (Bảo vệ tầng Gold)"]
```

---

## 3. CẤU TRÚC THƯ MỤC DỰ ÁN (PROJECT LAYOUT)

```text
ecommerce-dataops-pipeline/
├── config/
│   ├── postgres_source/          # Script DDL khởi tạo PostgreSQL nguồn
│   └── prometheus.yml            # Cấu hình scrape Prometheus
├── data/                         # Bộ dữ liệu mẫu CSV Olist E-Commerce
├── docker/
│   └── Dockerfile.spark          # Dockerfile Spark Master/Worker tích hợp Great Expectations
├── run_auto/                     # Bộ script tự động hóa chạy một chạm (.bat)
│   ├── feed_data.bat             # Bơm giao dịch mô phỏng & Tiêm lỗi Chaos
│   ├── run_bronze.bat            # Đồng bộ dữ liệu sang Bronze Delta Lake
│   ├── run_silver.bat            # Chuyển đổi & làm sạch tầng Silver
│   ├── run_quality_test.bat      # Chạy kiểm thử chất lượng Great Expectations
│   └── run_gold.bat              # Xây dựng Star Schema tầng Gold
├── spark_scripts/
│   ├── 01_ingest_bronze.py       # Pipeline Ingest Bronze (High Watermark)
│   ├── 02_transform_silver.py    # Pipeline Clean & Upsert Silver
│   ├── 03_transform_gold.py      # Pipeline Star Schema Kimball tầng Gold
│   ├── quality_tests/            # Module kiểm thử chất lượng dữ liệu
│   │   ├── README.md             # Hướng dẫn chi tiết kiểm định chất lượng
│   │   ├── 04_validate_quality.py# Script thực thi Great Expectations
│   │   └── expectations_config.py# Ma trận luật kiểm thử Silver & Gold
│   └── simulator/                # Module mô phỏng giao dịch & Chaos testing
│       ├── README.md             # Hướng dẫn chi tiết bộ mô phỏng
│       └── feed_transactions.py  # Script mô phỏng & tiêm 6 loại lỗi nghiệp vụ
├── docker-compose.yml            # Cụm dịch vụ Docker (Spark, MinIO, DB, Airflow, Prom, Grafana)
└── README.md                     # Tài liệu tổng quan dự án
```

---

## 4. HƯỚNG DẪN KHỞI CHẠY TOÀN TRÌNH (QUICKSTART GUIDE)

### Bước 1: Khởi động các cụm dịch vụ hạ tầng Docker
```powershell
docker compose up -d
```
*Kiểm tra trạng thái các container:*
```powershell
docker compose ps
```

### Bước 2: Bơm dữ liệu mô phỏng vào PostgreSQL nguồn
```powershell
# Nạp 1 ngày dữ liệu thông thường:
.\run_auto\feed_data.bat --days 1

# Hoặc nạp kèm tiêm lỗi Chaos để kiểm tra Quality Gate:
.\run_auto\feed_data.bat --inject-fault --fault-type random
```

### Bước 3: Đồng bộ dữ liệu sang tầng Bronze (Delta Lake)
```powershell
.\run_auto\run_bronze.bat
```

### Bước 4: Chuyển đổi và làm sạch sang tầng Silver (Delta Lake)
```powershell
.\run_auto\run_silver.bat
```

### Bước 5: Kiểm định chất lượng dữ liệu với Great Expectations
```powershell
# Kiểm tra toàn bộ bảng tầng Silver:
.\run_auto\run_quality_test.bat

# Hoặc kiểm tra cả 2 tầng Silver và Gold:
.\run_auto\run_quality_test.bat --layer all
```

### Bước 6: Chuyển đổi dữ liệu sang mô hình Star Schema tầng Gold
```powershell
.\run_auto\run_gold.bat
```

---

## 5. CỔNG GIAO DIỆN QUẢN TRỊ & GIÁM SÁT

| Giao Diện Quản Trị | Địa Chỉ Truy Cập | Tài Khoản / Mật Khẩu | Mục Đích Quan Sát |
|:---|:---|:---|:---|
| **MinIO Object Storage** | `http://localhost:9001` | `admin` / `password123` | Quản trị bucket `lakehouse` (`bronze/`, `silver/`, `gold/`) |
| **Spark Master UI** | `http://localhost:8081` | Không yêu cầu | Giám sát trạng thái cụm Spark Jobs và Worker |
| **PostgreSQL Database** | `localhost:5433` (db: `olist_db`) | `admin` / `admin` | Cơ sở dữ liệu nguồn OLTP |
| **pgAdmin Web** | `http://localhost:5050` | `admin@admin.com` / `admin` | Giao diện quản trị trực quan PostgreSQL |
| **Grafana Dashboard** | `http://localhost:3000` | `admin` / `admin` | Giám sát Throughput, Quality Pass Rate % |
| **Prometheus Server** | `http://localhost:9090` | Không yêu cầu | Tra cứu PromQL và scrape targets |
| **Apache Airflow** | `http://localhost:8080` | `airflow` / `airflow` | Điều phối DAG pipeline tự động |