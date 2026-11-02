@echo off
setlocal enabledelayedexpansion

REM ===============================================================================
REM   BRAZILIAN E-COMMERCE (OLIST) DATA LAKEHOUSE DATAOPS PIPELINE
REM            Bronze Ingestion Runner (PostgreSQL -> Delta Lake)
REM ===============================================================================

chcp 65001 >nul
set "PYTHONIOENCODING=utf-8"

cd /d "%~dp0.."

title Olist DataOps - Bronze Ingestion Runner

REM Check for non-interactive flag
set "NO_PAUSE=0"
set "PASSTHROUGH_ARGS="

:PARSE_ARGS
if "%~1"=="" goto ARGS_DONE
if /i "%~1"=="--no-pause" (
    set "NO_PAUSE=1"
    shift
    goto PARSE_ARGS
)
if /i "%~1"=="-np" (
    set "NO_PAUSE=1"
    shift
    goto PARSE_ARGS
)
set "PASSTHROUGH_ARGS=!PASSTHROUGH_ARGS! %1"
shift
goto PARSE_ARGS

:ARGS_DONE

echo ===============================================================================
echo        BRAZILIAN E-COMMERCE (OLIST) DATA LAKEHOUSE - BRONZE INGESTION
echo         Dong Bo Du Lieu Thoi Gian Thuc Tu PostgreSQL Vao Delta Lake
echo ===============================================================================
echo.

REM ===============================================================================
REM 1. Kiem tra cac Docker containers bat buoc
REM ===============================================================================
echo [1/3] Kiem tra trang thai he thong Docker containers...

docker inspect -f "{{.State.Running}}" source_db 2>nul | findstr "true" >nul
if errorlevel 1 (
    echo [LOI] Container 'source_db' chua khoi dong! Vui long chay: docker compose up -d
    goto ERROR
)

docker inspect -f "{{.State.Running}}" minio_s3 2>nul | findstr "true" >nul
if errorlevel 1 (
    echo [LOI] Container 'minio_s3' chua khoi dong! Vui long chay: docker compose up -d
    goto ERROR
)

docker inspect -f "{{.State.Running}}" spark_master 2>nul | findstr "true" >nul
if errorlevel 1 (
    echo [LOI] Container 'spark_master' chua khoi dong! Vui long chay: docker compose up -d
    goto ERROR
)

docker inspect -f "{{.State.Running}}" spark_worker 2>nul | findstr "true" >nul
if errorlevel 1 (
    echo [LOI] Container 'spark_worker' chua khoi dong! Vui long chay: docker compose up -d
    goto ERROR
)

echo [OK] Toan bo cac container (source_db, minio_s3, spark_master, spark_worker) dang hoat dong.

REM ===============================================================================
REM 2. Chuan bi Spark Cache va thong tin xac thuc MinIO S3
REM ===============================================================================
echo.
echo [2/3] Chuan bi moi truong thuc thi Spark...

docker exec spark_master sh -c "mkdir -p /tmp/spark-ivy/cache /tmp/spark-ivy/jars" >nul 2>&1

set "MINIO_USER=admin"
set "MINIO_PASS=password123"

for /f "delims=" %%i in ('docker exec minio_s3 printenv MINIO_ROOT_USER 2^>nul') do (
    set "MINIO_USER=%%i"
)
for /f "delims=" %%i in ('docker exec minio_s3 printenv MINIO_ROOT_PASSWORD 2^>nul') do (
    set "MINIO_PASS=%%i"
)

echo [OK] Thong tin ket noi MinIO da duoc thiet lap.

REM ===============================================================================
REM 3. Thuc thi Spark Bronze Ingestion Job
REM ===============================================================================
echo.
echo [3/3] Dang khoi chay Spark Ingestion Job...
echo.

docker exec spark_master ^
  /opt/spark/bin/spark-submit ^
  --master spark://spark-master:7077 ^
  --conf "spark.jars.ivy=/tmp/spark-ivy" ^
  --packages "io.delta:delta-spark_2.12:3.1.0,org.apache.hadoop:hadoop-aws:3.3.4,org.postgresql:postgresql:42.6.0" ^
  --repositories "https://repo.maven.apache.org/maven2" ^
  --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" ^
  --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" ^
  --conf "spark.hadoop.fs.s3a.endpoint=http://minio:9000" ^
  --conf "spark.hadoop.fs.s3a.access.key=%MINIO_USER%" ^
  --conf "spark.hadoop.fs.s3a.secret.key=%MINIO_PASS%" ^
  --conf "spark.hadoop.fs.s3a.path.style.access=true" ^
  --conf "spark.hadoop.fs.s3a.connection.ssl.enabled=false" ^
  --conf "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem" ^
  --conf "spark.sql.session.timeZone=UTC" ^
  /opt/spark/spark_scripts/01_ingest_bronze.py !PASSTHROUGH_ARGS!

if errorlevel 1 (
    goto ERROR
)

echo.
echo ===============================================================================
echo                       DONG BO TANG BRONZE THANH CONG!
echo ===============================================================================
echo  Diem luu tru Delta Lake : s3a://lakehouse/bronze/
echo  Giao dien quan ly MinIO  : http://localhost:9001
echo ===============================================================================
echo.

if "!NO_PAUSE!"=="0" pause
exit /b 0

:ERROR
echo.
echo ===============================================================================
echo                        DONG BO TANG BRONZE THAT BAI!
echo ===============================================================================
echo Vui long kiem tra lai nhat ky loi cua Spark hoac trang thai cac containers.
echo ===============================================================================
echo.
if "!NO_PAUSE!"=="0" pause
exit /b 1
