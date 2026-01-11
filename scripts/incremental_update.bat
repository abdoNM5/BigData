@echo off
REM ============================================================
REM INCREMENTAL DAILY UPDATE (Windows Batch)
REM - Generates data for TODAY only
REM - Ingests TODAY's data to HDFS (preserves old data)
REM - INSERTS new data into existing tables (NO DROP!)
REM Schedule with Task Scheduler to run daily at 1:00 AM
REM ============================================================

cd /d C:\Users\nmira\Desktop\BigData

REM Get today's date in YYYY-MM-DD format
for /f "tokens=2 delims==" %%a in ('wmic os get LocalDateTime /value') do set dt=%%a
set TODAY=%dt:~0,4%-%dt:~4,2%-%dt:~6,2%

echo ============================================
echo   INCREMENTAL PIPELINE: %TODAY%
echo ============================================

REM Step 1: Check if Docker is running
docker ps > nul 2>&1
if errorlevel 1 (
    echo [ERROR] Docker is not running. Starting docker-compose...
    docker-compose up -d
    echo Waiting 2 minutes for services to start...
    timeout /t 120 /nobreak > nul
)

REM Step 2: Generate new data for TODAY ONLY
echo [STEP 1] Generating data for %TODAY%...
python data_generation.py %TODAY%

REM Step 3: Ingest TODAY's data to HDFS (doesn't touch old data)
echo [STEP 2] Ingesting %TODAY% to HDFS...
docker exec namenode1 bash /ingest.sh %TODAY%

REM Step 4: Sync partitions (adds new partition, keeps old ones)
echo [STEP 3] Syncing partitions...
docker exec trino-coordinator trino --execute "CALL hdfs.system.sync_partition_metadata('raw', 'orders', 'ADD')"
docker exec trino-coordinator trino --execute "CALL hdfs.system.sync_partition_metadata('raw', 'stock', 'ADD')"

REM Step 5: INSERT new data into Silver tables (NO DROP!)
echo [STEP 4] Inserting new data into Silver tables...

REM Check if today's data already exists in order_items
docker exec trino-coordinator trino --execute "SELECT COUNT(*) FROM hdfs.silver.order_items WHERE ds = '%TODAY%'" > temp_count.txt 2>&1
findstr /C:"0" temp_count.txt > nul
if %errorlevel% == 0 (
    echo   -> Inserting into order_items...
    docker exec trino-coordinator trino --execute "INSERT INTO hdfs.silver.order_items SELECT o.order_id, o.store_id, CAST(o.timestamp AS TIMESTAMP) AS order_timestamp, item_product_id AS product_id, item_quantity AS quantity, o.ds FROM hdfs.raw.orders o CROSS JOIN UNNEST(o.items) AS t(item_product_id, item_quantity) WHERE o.ds = '%TODAY%'"
) else (
    echo   -> order_items already has data for %TODAY%, skipping
)

REM Check if today's data already exists in enriched_stock
docker exec trino-coordinator trino --execute "SELECT COUNT(*) FROM hdfs.silver.enriched_stock WHERE ds = '%TODAY%'" > temp_count.txt 2>&1
findstr /C:"0" temp_count.txt > nul
if %errorlevel% == 0 (
    echo   -> Inserting into enriched_stock...
    docker exec trino-coordinator trino --execute "INSERT INTO hdfs.silver.enriched_stock SELECT s.warehouse_id, CAST(s.product_id AS INTEGER) AS product_id, p.name AS product_name, p.sku, p.category, CAST(s.available_stock AS INTEGER) AS available_stock, CAST(s.reserved_stock AS INTEGER) AS reserved_stock, (CAST(s.available_stock AS INTEGER) - CAST(s.reserved_stock AS INTEGER)) AS net_available, p.safety_stock, CASE WHEN (CAST(s.available_stock AS INTEGER) - CAST(s.reserved_stock AS INTEGER)) < p.safety_stock THEN true ELSE false END AS needs_reorder, s.snapshot_date, s.ds FROM hdfs.raw.stock s JOIN procurement_db.public.products p ON CAST(s.product_id AS INTEGER) = p.product_id WHERE s.ds = '%TODAY%'"
) else (
    echo   -> enriched_stock already has data for %TODAY%, skipping
)

REM Check if today's data already exists in enriched_orders
docker exec trino-coordinator trino --execute "SELECT COUNT(*) FROM hdfs.silver.enriched_orders WHERE ds = '%TODAY%'" > temp_count.txt 2>&1
findstr /C:"0" temp_count.txt > nul
if %errorlevel% == 0 (
    echo   -> Inserting into enriched_orders...
    docker exec trino-coordinator trino --execute "INSERT INTO hdfs.silver.enriched_orders SELECT o.order_id, o.store_id, CAST(o.timestamp AS TIMESTAMP) AS order_timestamp, item_product_id AS product_id, item_quantity AS quantity, p.name AS product_name, p.sku, p.category, p.price AS unit_price, (item_quantity * COALESCE(p.price, 0)) AS line_total, o.ds FROM hdfs.raw.orders o CROSS JOIN UNNEST(o.items) AS t(item_product_id, item_quantity) JOIN procurement_db.public.products p ON item_product_id = p.product_id WHERE o.ds = '%TODAY%'"
) else (
    echo   -> enriched_orders already has data for %TODAY%, skipping
)

del temp_count.txt 2>nul

REM Step 6: Rebuild Gold tables (aggregations must be refreshed)
echo [STEP 5] Refreshing Gold tables (aggregations)...
docker exec trino-coordinator trino --execute "DROP TABLE IF EXISTS hdfs.gold.daily_sales_by_store; CREATE TABLE hdfs.gold.daily_sales_by_store AS SELECT ds, store_id, COUNT(DISTINCT order_id) AS total_orders, SUM(quantity) AS total_quantity, SUM(line_total) AS total_revenue FROM hdfs.silver.enriched_orders GROUP BY ds, store_id"

docker exec trino-coordinator trino --execute "DROP TABLE IF EXISTS hdfs.gold.product_sales_summary; CREATE TABLE hdfs.gold.product_sales_summary AS SELECT ds, product_id, product_name, category, SUM(quantity) AS total_quantity_sold, SUM(line_total) AS total_revenue, COUNT(DISTINCT order_id) AS number_of_orders FROM hdfs.silver.enriched_orders GROUP BY ds, product_id, product_name, category"

docker exec trino-coordinator trino --execute "DROP TABLE IF EXISTS hdfs.gold.store_performance; CREATE TABLE hdfs.gold.store_performance AS SELECT store_id, COUNT(DISTINCT order_id) AS total_orders, COUNT(DISTINCT product_id) AS unique_products_sold, SUM(quantity) AS total_items_sold, SUM(line_total) AS total_revenue FROM hdfs.silver.enriched_orders GROUP BY store_id"

docker exec trino-coordinator trino --execute "DROP TABLE IF EXISTS hdfs.gold.inventory_status; CREATE TABLE hdfs.gold.inventory_status AS SELECT warehouse_id, COUNT(DISTINCT product_id) AS total_products, SUM(available_stock) AS total_available_stock, SUM(reserved_stock) AS total_reserved_stock, SUM(net_available) AS total_net_available FROM hdfs.silver.enriched_stock GROUP BY warehouse_id"

docker exec trino-coordinator trino --execute "DROP TABLE IF EXISTS hdfs.gold.reorder_alerts; CREATE TABLE hdfs.gold.reorder_alerts AS SELECT s.snapshot_date AS alert_date, s.product_id, s.product_name, s.sku, s.warehouse_id, s.available_stock, s.net_available, s.safety_stock, sup.name AS supplier_name FROM hdfs.silver.enriched_stock s JOIN procurement_db.public.products p ON s.product_id = p.product_id JOIN procurement_db.public.suppliers sup ON p.supplier_id = sup.supplier_id WHERE s.needs_reorder = true"

REM Step 7: Export Gold tables to output folder
echo [STEP 6] Exporting Gold tables to output/%TODAY%/...

REM Create output directory for today (delete if exists to replace old files)
set OUTPUT_DIR=C:\Users\nmira\Desktop\BigData\output\%TODAY%
if exist "%OUTPUT_DIR%" (
    echo   -> Removing old exports for %TODAY%...
    rmdir /s /q "%OUTPUT_DIR%"
)
mkdir "%OUTPUT_DIR%"

REM Export each Gold table to CSV
echo   -> Exporting daily_sales_by_store.csv...
docker exec trino-coordinator trino --output-format CSV_HEADER --execute "SELECT * FROM hdfs.gold.daily_sales_by_store ORDER BY ds, store_id" > "%OUTPUT_DIR%\daily_sales_by_store.csv"

echo   -> Exporting product_sales_summary.csv...
docker exec trino-coordinator trino --output-format CSV_HEADER --execute "SELECT * FROM hdfs.gold.product_sales_summary ORDER BY ds, total_revenue DESC" > "%OUTPUT_DIR%\product_sales_summary.csv"

echo   -> Exporting store_performance.csv...
docker exec trino-coordinator trino --output-format CSV_HEADER --execute "SELECT * FROM hdfs.gold.store_performance ORDER BY total_revenue DESC" > "%OUTPUT_DIR%\store_performance.csv"

echo   -> Exporting inventory_status.csv...
docker exec trino-coordinator trino --output-format CSV_HEADER --execute "SELECT * FROM hdfs.gold.inventory_status ORDER BY warehouse_id" > "%OUTPUT_DIR%\inventory_status.csv"

echo   -> Exporting reorder_alerts.csv...
docker exec trino-coordinator trino --output-format CSV_HEADER --execute "SELECT * FROM hdfs.gold.reorder_alerts ORDER BY product_id" > "%OUTPUT_DIR%\reorder_alerts.csv"

REM Also export as JSON for flexibility
echo   -> Exporting JSON files...
docker exec trino-coordinator trino --output-format JSON --execute "SELECT * FROM hdfs.gold.daily_sales_by_store" > "%OUTPUT_DIR%\daily_sales_by_store.json"
docker exec trino-coordinator trino --output-format JSON --execute "SELECT * FROM hdfs.gold.product_sales_summary" > "%OUTPUT_DIR%\product_sales_summary.json"
docker exec trino-coordinator trino --output-format JSON --execute "SELECT * FROM hdfs.gold.store_performance" > "%OUTPUT_DIR%\store_performance.json"
docker exec trino-coordinator trino --output-format JSON --execute "SELECT * FROM hdfs.gold.inventory_status" > "%OUTPUT_DIR%\inventory_status.json"
docker exec trino-coordinator trino --output-format JSON --execute "SELECT * FROM hdfs.gold.reorder_alerts" > "%OUTPUT_DIR%\reorder_alerts.json"

echo   -> Gold tables exported to: %OUTPUT_DIR%

echo ============================================
echo   INCREMENTAL UPDATE COMPLETE FOR %TODAY%
echo   - Bronze: New partition added
echo   - Silver: New data inserted (old data preserved)
echo   - Gold: Aggregations refreshed
echo   - Output: Exported to output/%TODAY%/
echo ============================================
