@echo off
REM ===============================================================================
REM   Olist DataOps - Load / Feed Data Convenience Wrapper
REM   Chạy bộ công cụ nạp dữ liệu giao dịch feed_data.bat
REM ===============================================================================
call "%~dp0feed_data.bat" %*
exit /b %ERRORLEVEL%
