@echo off
setlocal

REM ==========================================
REM Move to project root
REM ==========================================
cd /d "%~dp0.."

title Olist Gold Transformation

echo ==========================================
echo        OLIST GOLD TRANSFORMATION
echo ==========================================
echo.

REM ==========================================
REM 1. Check containers
REM ==========================================
echo [1/4] Checking containers...

docker inspect -f "{{.State.Running}}" minio_s3 2>nul | findstr "true" >nul
if errorlevel 1 (
    echo [ERROR] minio_s3 is not running.
    goto ERROR
)

docker inspect -f "{{.State.Running}}" spark_master 2>nul | findstr "true" >nul
if errorlevel 1 (
    echo [ERROR] spark_master is not running.
    goto ERROR
)

docker inspect -f "{{.State.Running}}" spark_worker 2>nul | findstr "true" >nul
if errorlevel 1 (
    echo [ERROR] spark_worker is not running.
    goto ERROR
)

echo Required containers are running.

REM ==========================================
REM 2. Prepare Ivy cache
REM ==========================================
echo.
echo [2/4] Preparing Spark dependency cache...

docker exec spark_master sh -c "mkdir -p /tmp/spark-ivy/cache /tmp/spark-ivy/jars"

if errorlevel 1 (
    echo [ERROR] Cannot prepare Spark cache.
    goto ERROR
)

REM ==========================================
REM 3. Read MinIO credentials
REM ==========================================
echo.
echo [3/4] Reading MinIO credentials...

for /f "delims=" %%i in ('docker exec minio_s3 printenv MINIO_ROOT_USER') do (
    set "MINIO_USER=%%i"
)

for /f "delims=" %%i in ('docker exec minio_s3 printenv MINIO_ROOT_PASSWORD') do (
    set "MINIO_PASS=%%i"
)

if "%MINIO_USER%"=="" (
    echo [ERROR] Cannot read MINIO_ROOT_USER.
    goto ERROR
)

if "%MINIO_PASS%"=="" (
    echo [ERROR] Cannot read MINIO_ROOT_PASSWORD.
    goto ERROR
)

echo MinIO credentials loaded.

REM ==========================================
REM 4. Run Gold
REM ==========================================
echo.
echo [4/4] Running Gold transformation...
echo.

docker exec spark_master ^
  /opt/spark/bin/spark-submit ^
  --master spark://spark-master:7077 ^
  --conf "spark.jars.ivy=/tmp/spark-ivy" ^
  --packages "io.delta:delta-spark_2.12:3.1.0,org.apache.hadoop:hadoop-aws:3.3.4" ^
  --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" ^
  --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" ^
  --conf "spark.hadoop.fs.s3a.endpoint=http://minio:9000" ^
  --conf "spark.hadoop.fs.s3a.access.key=%MINIO_USER%" ^
  --conf "spark.hadoop.fs.s3a.secret.key=%MINIO_PASS%" ^
  --conf "spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider" ^
  --conf "spark.hadoop.fs.s3a.path.style.access=true" ^
  --conf "spark.hadoop.fs.s3a.connection.ssl.enabled=false" ^
  --conf "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem" ^
  --conf "spark.sql.session.timeZone=UTC" ^
  /opt/spark/spark_scripts/03_transform_gold.py --table all

if errorlevel 1 (
    goto ERROR
)

echo.
echo ==========================================
echo    GOLD TRANSFORMATION SUCCESS
echo ==========================================
echo.
echo Output:
echo s3a://lakehouse/gold/
echo.
echo Tables:
echo   - dim_date
echo   - dim_customers
echo   - dim_products
echo   - dim_sellers
echo   - fact_orders
echo   - fact_order_items
echo.

pause
exit /b 0

:ERROR
echo.
echo ==========================================
echo    GOLD TRANSFORMATION FAILED
echo ==========================================
echo.
pause
exit /b 1