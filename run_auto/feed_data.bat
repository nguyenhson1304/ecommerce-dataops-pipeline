@echo off
setlocal enabledelayedexpansion

REM ===============================================================================
REM   BRAZILIAN E-COMMERCE (OLIST) DATA LAKEHOUSE DATAOPS PIPELINE
REM       Bo Cong Cu Mo Phong Nap Du Lieu Theo Thoi Gian (Chronological Feeder)
REM ===============================================================================
REM
REM  [MO TA / DESCRIPTION]
REM    Mo phong luong giao dich thuc te cua san TMDT Olist vao PostgreSQL (source_db)
REM    theo trinh tu thoi gian thuc (order_purchase_timestamp tang dan).
REM
REM  [CAC LENH SU DUNG / USAGE INSTRUCTIONS]
REM    1. Kiem tra trang thai timeline va so don hien co:
REM         .\run_auto\feed_data.bat --status
REM
REM    2. Nap theo moc thoi gian tiep theo (Mac dinh: 1 ngay):
REM         .\run_auto\feed_data.bat                (Nap 1 ngay tiep theo)
REM         .\run_auto\feed_data.bat 2              (Nap 2 ngay tiep theo)
REM         .\run_auto\feed_data.bat --days 7       (Nap 7 ngay tiep theo)
REM
REM    3. Nap theo so luong don hang cu the tiep theo:
REM         .\run_auto\feed_data.bat --count 50
REM
REM    4. Mo phong phat dong du lieu lien tuc (Real-Time Stream):
REM         .\run_auto\feed_data.bat --stream
REM         .\run_auto\feed_data.bat --stream --interval 3
REM
REM    5. Kiem thu Data Quality Gate (Tiem ngau nhien du lieu loi / Chaos Testing):
REM         .\run_auto\feed_data.bat --inject-fault
REM         .\run_auto\feed_data.bat --inject-fault --fault-type price      (Gia am)
REM         .\run_auto\feed_data.bat --inject-fault --fault-type status     (Sai trang thai)
REM         .\run_auto\feed_data.bat --inject-fault --fault-type review     (Review 10 sao)
REM         .\run_auto\feed_data.bat --inject-fault --fault-type zip        (Zip code sai do dai)
REM         .\run_auto\feed_data.bat --inject-fault --fault-type payment    (Tien thanh toan am)
REM
REM    6. Reset toan bo database ve 0 de mo phong lai tu dau:
REM         .\run_auto\feed_data.bat --reset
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
) else (
    where python >nul 2>nul
    if not errorlevel 1 (
        set "PYTHON_CMD=python"
    ) else (
        where py >nul 2>nul
        if not errorlevel 1 (
            set "PYTHON_CMD=py"
        )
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
set "FEED_STATUS=%ERRORLEVEL%"

if %FEED_STATUS% EQU 0 (
    if not "%~1"=="--status" if not "%~1"=="--help" if not "%~1"=="-h" if not "%~1"=="--reset" (
        echo.
        echo [GOI Y TIEP THEO]
        echo De dong bo ngay luong du lieu moi nay vao Bronze Lakehouse:
        echo   .\run_auto\run_bronze.bat
        echo.
    )
)

exit /b %FEED_STATUS%
