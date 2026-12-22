# -*- coding: utf-8 -*-
"""
=============================================================================
PIPELINE ĐIỀU PHỐI TỰ ĐỘNG MEDALLION LAKEHOUSE (DATAOPS ENGINEERING)
Dự án: Brazilian E-Commerce (Olist) Data Lakehouse
Công nghệ: Apache Airflow 2.8.1 + Apache Spark 3.5.1 + Delta Lake + MinIO S3
=============================================================================
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

# Import Telegram Alerting Callbacks
from telegram_alert import send_telegram_failure_alert, send_telegram_success_alert

default_args = {
    'owner': 'dataops_team',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
    'on_failure_callback': send_telegram_failure_alert,
}

SPARK_SUBMIT_BASE = (
    "docker exec spark_master "
    "/opt/spark/bin/spark-submit "
    "--master spark://spark-master:7077 "
    "--conf spark.jars.ivy=/tmp/spark-ivy "
    "--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension "
    "--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog "
    "--conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 "
    "--conf spark.hadoop.fs.s3a.aws.credentials.provider=com.amazonaws.auth.EnvironmentVariableCredentialsProvider "
    "--conf spark.hadoop.fs.s3a.path.style.access=true "
    "--conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem "
    "--conf spark.sql.session.timeZone=UTC "
)

PACKAGES_BRONZE = "io.delta:delta-spark_2.12:3.1.0,org.apache.hadoop:hadoop-aws:3.3.4,org.postgresql:postgresql:42.6.0"
PACKAGES_COMMON = "io.delta:delta-spark_2.12:3.1.0,org.apache.hadoop:hadoop-aws:3.3.4"

with DAG(
    dag_id='olist_medallion_lakehouse_pipeline',
    default_args=default_args,
    description='Automated End-to-End Medallion Lakehouse Pipeline with Quality Gating (Manual Trigger / On-Demand)',
    schedule_interval=None,
    catchup=False,
    tags=['lakehouse', 'medallion', 'great_expectations', 'production'],
) as dag:

    # Task 0: Khởi đầu quy trình
    task_start = EmptyOperator(
        task_id='start_pipeline'
    )

    # Task 1: Nạp Bronze Delta Lake
    cmd_bronze = (
        f"{SPARK_SUBMIT_BASE} "
        f"--packages {PACKAGES_BRONZE} "
        "/opt/spark/spark_scripts/01_ingest_bronze.py"
    )
    task_bronze = BashOperator(
        task_id='ingest_bronze_layer',
        bash_command=cmd_bronze
    )

    # Task 2: Làm sạch & nạp Silver Delta Lake (MERGE INTO)
    cmd_silver = (
        f"{SPARK_SUBMIT_BASE} "
        f"--packages {PACKAGES_COMMON} "
        "/opt/spark/spark_scripts/02_transform_silver.py --table all"
    )
    task_silver = BashOperator(
        task_id='transform_silver_layer',
        bash_command=cmd_silver
    )

    # Task 3: Cổng DQ đặt duy nhất sau Silver (Fail-Fast Hard Gate + Business Audit)
    # Nếu vi phạm Hard Gate -> Exit 1 -> Task FAIL -> DỪNG PIPELINE trước khi lên Gold!
    cmd_quality_silver = (
        f"{SPARK_SUBMIT_BASE} "
        f"--packages {PACKAGES_COMMON} "
        "/opt/spark/spark_scripts/quality_tests/04_validate_quality.py --layer silver"
    )
    task_quality_silver = BashOperator(
        task_id='quality_gate_silver_layer',
        bash_command=cmd_quality_silver
    )

    # Task 4: Chuyển đổi Star Schema tầng Gold (Kimball 4 Dim + 2 Fact)
    # Lưu ý: Phân tích kinh doanh tầng Gold chạy tách riêng qua spark_scripts/05_gold_analytics.py
    cmd_gold = (
        f"{SPARK_SUBMIT_BASE} "
        f"--packages {PACKAGES_COMMON} "
        "/opt/spark/spark_scripts/03_transform_gold.py --table all"
    )
    task_gold = BashOperator(
        task_id='transform_gold_layer',
        bash_command=cmd_gold
    )

    # Task 5: Đồng bộ Catalog bảng Gold & BI Views lên Trino (File Metastore)
    task_sync_trino = BashOperator(
        task_id='sync_trino_gold_catalog',
        bash_command='python3 /opt/airflow/spark_scripts/06_register_trino_gold.py --url http://trino:8080 --timeout 120'
    )

    # Task 6: Hoàn thành pipeline thành công (gửi thông báo Telegram tổng kết)
    task_end = EmptyOperator(
        task_id='end_pipeline_success',
        on_success_callback=send_telegram_success_alert,
    )

    # Luồng chạy tuần tự 7 bước (Start -> Bronze -> Silver -> DQ Silver -> Gold -> Sync Trino -> End)
    (
        task_start
        >> task_bronze
        >> task_silver
        >> task_quality_silver
        >> task_gold
        >> task_sync_trino
        >> task_end
    )
