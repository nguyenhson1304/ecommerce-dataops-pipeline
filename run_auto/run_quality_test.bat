@echo off
setlocal
cd /d "%~dp0.."

title Olist Data Quality Testing (Great Expectations)

echo ==========================================
echo    OLIST DATA QUALITY TESTING (GX)
echo ==========================================
echo.

echo [1/3] Checking containers...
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

echo [2/3] Reading MinIO credentials...
for /f "delims=" %%i in ('docker exec minio_s3 printenv MINIO_ROOT_USER') do set "MINIO_USER=%%i"
for /f "delims=" %%i in ('docker exec minio_s3 printenv MINIO_ROOT_PASSWORD') do set "MINIO_PASS=%%i"

echo [3/3] Executing Great Expectations Validation Suite...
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
  --conf "spark.hadoop.fs.s3a.path.style.access=true" ^
  --conf "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem" ^
  /opt/spark/spark_scripts/quality_tests/04_validate_quality.py %*

if errorlevel 1 goto ERROR

echo.
echo ==========================================
echo    DATA QUALITY VALIDATION PASSED
echo ==========================================
exit /b 0

:ERROR
echo.
echo ==========================================
echo    DATA QUALITY VALIDATION FAILED
echo ==========================================
exit /b 1