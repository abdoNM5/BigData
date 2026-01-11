@echo off
REM ============================================================
REM ONE-TIME FULL INGESTION (Run once after fresh Docker setup)
REM This ingests ALL existing data files to HDFS
REM Use this ONLY when you need to rebuild from scratch
REM ============================================================

cd /d C:\Users\nmira\Desktop\BigData

echo ============================================
echo   FULL DATA INGESTION (One-Time Setup)
echo ============================================

echo [INFO] This will ingest ALL data files from the data folder to HDFS.
echo        Use this only for initial setup or recovery.
echo.

REM List available data files
echo Available data files:
dir /b data\orders_*.json 2>nul
echo.

set /p confirm="Continue with full ingestion? (y/N): "
if /i not "%confirm%"=="y" (
    echo Cancelled.
    exit /b 0
)

echo.
echo [STEP 1] Ingesting all data files to HDFS...

REM Loop through all order files and ingest each date
for %%f in (data\orders_*.json) do (
    REM Extract date from filename: orders_2025-12-31.json -> 2025-12-31
    set "filename=%%~nf"
    setlocal enabledelayedexpansion
    set "date_part=!filename:orders_=!"
    echo   Ingesting !date_part!...
    docker exec namenode1 bash /ingest.sh !date_part!
    endlocal
)

echo.
echo [STEP 2] Syncing partitions...
docker exec trino-coordinator trino --execute "CALL hdfs.system.sync_partition_metadata('raw', 'orders', 'ADD')"
docker exec trino-coordinator trino --execute "CALL hdfs.system.sync_partition_metadata('raw', 'stock', 'ADD')"

echo.
echo ============================================
echo   FULL INGESTION COMPLETE
echo   Now run: scripts\rebuild_tables.bat
echo ============================================
