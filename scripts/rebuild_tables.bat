@echo off
REM ============================================================
REM REBUILD TABLES (Run once after fresh Docker setup)
REM Creates Bronze, Silver, Gold tables from scratch
REM Use this ONLY when tables don't exist
REM ============================================================

cd /d C:\Users\nmira\Desktop\BigData

echo ============================================
echo   TABLE REBUILD (One-Time Setup)
echo ============================================

echo [STEP 1] Creating schemas...
docker exec trino-coordinator trino --execute "CREATE SCHEMA IF NOT EXISTS hdfs.raw WITH (location = 'hdfs://namenode:9000/raw')"
docker exec trino-coordinator trino --execute "CREATE SCHEMA IF NOT EXISTS hdfs.silver WITH (location = 'hdfs://namenode:9000/silver')"
docker exec trino-coordinator trino --execute "CREATE SCHEMA IF NOT EXISTS hdfs.gold WITH (location = 'hdfs://namenode:9000/gold')"

echo [STEP 2] Creating Bronze tables...
docker exec trino-coordinator trino --execute "DROP TABLE IF EXISTS hdfs.raw.orders"
docker exec trino-coordinator trino --execute "CREATE TABLE hdfs.raw.orders (order_id VARCHAR, timestamp VARCHAR, store_id VARCHAR, items ARRAY(ROW(product_id INTEGER, quantity INTEGER)), ds VARCHAR) WITH (format = 'JSON', partitioned_by = ARRAY['ds'], external_location = 'hdfs://namenode:9000/raw/orders')"

docker exec trino-coordinator trino --execute "DROP TABLE IF EXISTS hdfs.raw.stock"
docker exec trino-coordinator trino --execute "CREATE TABLE hdfs.raw.stock (warehouse_id VARCHAR, product_id VARCHAR, available_stock VARCHAR, reserved_stock VARCHAR, snapshot_date VARCHAR, ds VARCHAR) WITH (format = 'CSV', skip_header_line_count = 1, partitioned_by = ARRAY['ds'], external_location = 'hdfs://namenode:9000/raw/stock')"

echo [STEP 3] Syncing Bronze partitions...
docker exec trino-coordinator trino --execute "CALL hdfs.system.sync_partition_metadata('raw', 'orders', 'ADD')"
docker exec trino-coordinator trino --execute "CALL hdfs.system.sync_partition_metadata('raw', 'stock', 'ADD')"

echo [STEP 4] Creating Silver tables...
docker exec trino-coordinator trino --execute "DROP TABLE IF EXISTS hdfs.silver.order_items"
docker exec trino-coordinator trino --execute "CREATE TABLE hdfs.silver.order_items AS SELECT o.order_id, o.store_id, CAST(o.timestamp AS TIMESTAMP) AS order_timestamp, item_product_id AS product_id, item_quantity AS quantity, o.ds FROM hdfs.raw.orders o CROSS JOIN UNNEST(o.items) AS t(item_product_id, item_quantity)"

docker exec trino-coordinator trino --execute "DROP TABLE IF EXISTS hdfs.silver.enriched_stock"
docker exec trino-coordinator trino --execute "CREATE TABLE hdfs.silver.enriched_stock AS SELECT s.warehouse_id, CAST(s.product_id AS INTEGER) AS product_id, p.name AS product_name, p.sku, p.category, CAST(s.available_stock AS INTEGER) AS available_stock, CAST(s.reserved_stock AS INTEGER) AS reserved_stock, (CAST(s.available_stock AS INTEGER) - CAST(s.reserved_stock AS INTEGER)) AS net_available, p.safety_stock, CASE WHEN (CAST(s.available_stock AS INTEGER) - CAST(s.reserved_stock AS INTEGER)) < p.safety_stock THEN true ELSE false END AS needs_reorder, s.snapshot_date, s.ds FROM hdfs.raw.stock s JOIN procurement_db.public.products p ON CAST(s.product_id AS INTEGER) = p.product_id"

docker exec trino-coordinator trino --execute "DROP TABLE IF EXISTS hdfs.silver.enriched_orders"
docker exec trino-coordinator trino --execute "CREATE TABLE hdfs.silver.enriched_orders AS SELECT o.order_id, o.store_id, CAST(o.timestamp AS TIMESTAMP) AS order_timestamp, item_product_id AS product_id, item_quantity AS quantity, p.name AS product_name, p.sku, p.category, p.price AS unit_price, (item_quantity * COALESCE(p.price, 0)) AS line_total, o.ds FROM hdfs.raw.orders o CROSS JOIN UNNEST(o.items) AS t(item_product_id, item_quantity) JOIN procurement_db.public.products p ON item_product_id = p.product_id"

echo [STEP 5] Creating Gold tables...
docker exec trino-coordinator trino --execute "DROP TABLE IF EXISTS hdfs.gold.daily_sales_by_store"
docker exec trino-coordinator trino --execute "CREATE TABLE hdfs.gold.daily_sales_by_store AS SELECT ds, store_id, COUNT(DISTINCT order_id) AS total_orders, SUM(quantity) AS total_quantity, SUM(line_total) AS total_revenue FROM hdfs.silver.enriched_orders GROUP BY ds, store_id"

docker exec trino-coordinator trino --execute "DROP TABLE IF EXISTS hdfs.gold.product_sales_summary"
docker exec trino-coordinator trino --execute "CREATE TABLE hdfs.gold.product_sales_summary AS SELECT ds, product_id, product_name, category, SUM(quantity) AS total_quantity_sold, SUM(line_total) AS total_revenue, COUNT(DISTINCT order_id) AS number_of_orders FROM hdfs.silver.enriched_orders GROUP BY ds, product_id, product_name, category"

docker exec trino-coordinator trino --execute "DROP TABLE IF EXISTS hdfs.gold.store_performance"
docker exec trino-coordinator trino --execute "CREATE TABLE hdfs.gold.store_performance AS SELECT store_id, COUNT(DISTINCT order_id) AS total_orders, COUNT(DISTINCT product_id) AS unique_products_sold, SUM(quantity) AS total_items_sold, SUM(line_total) AS total_revenue FROM hdfs.silver.enriched_orders GROUP BY store_id"

docker exec trino-coordinator trino --execute "DROP TABLE IF EXISTS hdfs.gold.inventory_status"
docker exec trino-coordinator trino --execute "CREATE TABLE hdfs.gold.inventory_status AS SELECT warehouse_id, COUNT(DISTINCT product_id) AS total_products, SUM(available_stock) AS total_available_stock, SUM(reserved_stock) AS total_reserved_stock, SUM(net_available) AS total_net_available FROM hdfs.silver.enriched_stock GROUP BY warehouse_id"

docker exec trino-coordinator trino --execute "DROP TABLE IF EXISTS hdfs.gold.reorder_alerts"
docker exec trino-coordinator trino --execute "CREATE TABLE hdfs.gold.reorder_alerts AS SELECT s.snapshot_date AS alert_date, s.product_id, s.product_name, s.sku, s.warehouse_id, s.available_stock, s.net_available, s.safety_stock, sup.name AS supplier_name FROM hdfs.silver.enriched_stock s JOIN procurement_db.public.products p ON s.product_id = p.product_id JOIN procurement_db.public.suppliers sup ON p.supplier_id = sup.supplier_id WHERE s.needs_reorder = true"

echo ============================================
echo   TABLE REBUILD COMPLETE
echo   All Bronze, Silver, Gold tables created!
echo ============================================

echo.
echo Verifying table counts...
docker exec trino-coordinator trino --execute "SELECT 'raw.orders' as tbl, COUNT(*) FROM hdfs.raw.orders UNION ALL SELECT 'silver.order_items', COUNT(*) FROM hdfs.silver.order_items UNION ALL SELECT 'gold.daily_sales', COUNT(*) FROM hdfs.gold.daily_sales_by_store"
