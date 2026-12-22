@echo off
chcp 65001 >nul
setlocal
cd /d "%~dp0.."

title Olist Sync Trino Gold Catalog

echo ==========================================
echo    OLIST SYNC TRINO GOLD CATALOG
echo ==========================================
echo.

python "%~dp0..\spark_scripts\06_register_trino_gold.py" --url http://localhost:8082
if errorlevel 1 (
    echo.
    echo ==========================================
    echo    SYNC TRINO GOLD CATALOG FAILED
    echo ==========================================
    exit /b 1
)

echo.
echo ==========================================
echo    SYNC TRINO GOLD CATALOG PASSED
echo ==========================================
exit /b 0
