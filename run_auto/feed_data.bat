@echo off
setlocal enabledelayedexpansion

REM ===============================================================================
REM   BRAZILIAN E-COMMERCE (OLIST) DATA LAKEHOUSE DATAOPS PIPELINE
REM       Bo Cong Cu Nap Du Lieu Theo Trinh Tu Thoi Gian (Chronological Feeder)
REM ===============================================================================
REM
REM  [MO TA / DESCRIPTION]
REM    Day la cong cu mo phong hanh vi khach hang dat hang thuc te tren Olist,
REM    bom du lieu vao PostgreSQL (source_db) theo TRINH TU THOI GIAN THUC TE
REM    (order_purchase_timestamp tu nam 2016 den 2018), KHONG dung so luong ngau nhien.
REM
REM  [NGUYEN TAC VAN HANH & CHONG TRUNG LAP]
REM    1. Kho du lieu nguon chua 99,441 don hang lich su (bang orders_raw).
REM    2. Moi lan chay, Feeder tim moc thoi gian tiep theo chua duoc nap va lay
REM       chinh xac so luong don hang thuc te ma khach hang da dat trong khoang do.
REM    3. KHI DA NAP: Khong bao gio bi nap trung lap (WHERE order_id NOT IN ...).
REM    4. KHI VAO LAKEHOUSE: Silver layer su dung MERGE INTO (Upsert) dua tren Primary
REM       Key (order_id), dam bao tuyet doi 0% ban ghi du thua (Idempotency).
REM
REM  [CAC LENH SU DUNG / USAGE INSTRUCTIONS]
REM
REM    1. Kiem tra vi tri moc thoi gian va so don hien co:
REM         .\run_auto\feed_data.bat --status
REM
REM    2. Nap theo moc thoi gian tiep theo (Mac dinh: 1 ngay tiep theo):
REM         .\run_auto\feed_data.bat                     (Nap 1 ngay tiep theo)
REM         .\run_auto\feed_data.bat --step day          (Nap 1 ngay tiep theo)
REM         .\run_auto\feed_data.bat --step week         (Nap 1 tuan tiep theo)
REM         .\run_auto\feed_data.bat --step month        (Nap 1 thang tiep theo)
REM
REM    3. Nap so ngay tuy chon:
REM         .\run_auto\feed_data.bat --days 3            (Nap 3 ngay tiep theo)
REM         .\run_auto\feed_data.bat --days 7            (Nap 7 ngay tiep theo)
REM         .\run_auto\feed_data.bat --days 30           (Nap 30 ngay tiep theo)
REM
REM    4. Nap chinh xac so luong don hang tiep theo:
REM         .\run_auto\feed_data.bat --count 50
REM
REM    5. Mo phong dong chay lien tuc tu dong theo thoi gian (Real-Time Stream):
REM         .\run_auto\feed_data.bat --stream
REM         .\run_auto\feed_data.bat --stream --interval 3
REM         -> Tu dong nap lan luot tung ngay theo dong lich su Olist (Ctrl + C de dung).
REM
REM    6. Thu nghiem kiem thu Data Quality Gate (Tiem loi bat thuong):
REM         .\run_auto\feed_data.bat --inject-fault
REM         -> Co tinh chen gia tri tien am de Quality Gate bat va dua vao quarantine.
REM
REM    7. Reset toan bo database ve 0 de mo phong lai tu dau:
REM         .\run_auto\feed_data.bat --reset
REM
REM    8. Xem tro giup:
REM         .\run_auto\feed_data.bat --help
REM ===============================================================================

chcp 65001 >nul
set "PYTHONIOENCODING=utf-8"

cd /d "%~dp0.."

title Olist DataOps - Chronological Transaction Feeder

REM -------------------------------------------------------------------------------
REM 1. Kiem tra container PostgreSQL source_db
REM -------------------------------------------------------------------------------
docker inspect -f "{{.State.Running}}" source_db 2>nul | findstr "true" >nul
if errorlevel 1 (
    echo.
    echo [LOI] Container 'source_db' chua khoi dong!
    echo Vui long chay: docker compose up -d
    echo.
    exit /b 1
)

REM -------------------------------------------------------------------------------
REM 2. Tim trinh thuc thi Python phu hop (.venv hoac System Python)
REM -------------------------------------------------------------------------------
set "PYTHON_CMD="
if exist "%~dp0..\.venv\Scripts\python.exe" (
    set "PYTHON_CMD=%~dp0..\.venv\Scripts\python.exe"
) else if exist "D:\TLCN\ecommerce-dataops-pipeline\.venv\Scripts\python.exe" (
    set "PYTHON_CMD=D:\TLCN\ecommerce-dataops-pipeline\.venv\Scripts\python.exe"
) else (
    where python >nul 2>nul
    if not errorlevel 1 (
        set "PYTHON_CMD=python"
    )
)

if "%PYTHON_CMD%"=="" (
    echo.
    echo [LOI] Khong tim thay Python! Vui long cai dat Python hoac kich hoat .venv.
    echo.
    exit /b 1
)

REM -------------------------------------------------------------------------------
REM 3. Thuc thi script nap giao dich Python
REM -------------------------------------------------------------------------------
"%PYTHON_CMD%" "spark_scripts\simulator\feed_transactions.py" %*
exit /b %ERRORLEVEL%
