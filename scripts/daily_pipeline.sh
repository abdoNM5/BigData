#!/bin/bash

# ============================================================
# AUTOMATED DAILY PIPELINE
# Description: Generates data, ingests to HDFS, updates tables
# Schedule with cron: 0 1 * * * /path/to/daily_pipeline.sh
# ============================================================

set -e  # Exit on error

# Configuration
TODAY=$(date +%F)
LOG_FILE="/var/log/pipeline_${TODAY}.log"
TRINO_HOST="trino-coordinator"
TRINO_PORT="8080"

log() {
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] $1" | tee -a $LOG_FILE
}

# ============================================================
# STEP 1: Check if data for today already exists in HDFS
# ============================================================
log "=== Starting Daily Pipeline for $TODAY ==="

if hdfs dfs -test -d /raw/orders/ds=$TODAY 2>/dev/null; then
    log "[SKIP] Data for $TODAY already exists in HDFS"
else
    # ============================================================
    # STEP 2: Ingest today's data to HDFS
    # ============================================================
    log "[INFO] Ingesting data for $TODAY..."
    
    ORDER_FILE="/data/orders_$TODAY.json"
    INVENTORY_FILE="/data/inventory_$TODAY.csv"
    
    if [ ! -f "$ORDER_FILE" ] || [ ! -f "$INVENTORY_FILE" ]; then
        log "[ERROR] Data files not found for $TODAY. Run data_generation.py first."
        exit 1
    fi
    
    # Create partitions and upload
    hdfs dfs -mkdir -p /raw/orders/ds=$TODAY
    hdfs dfs -mkdir -p /raw/stock/ds=$TODAY
    hdfs dfs -put -f $ORDER_FILE /raw/orders/ds=$TODAY/
    hdfs dfs -put -f $INVENTORY_FILE /raw/stock/ds=$TODAY/
    
    log "[SUCCESS] Data ingested to HDFS"
fi

# ============================================================
# STEP 3: Sync partitions in Trino
# ============================================================
log "[INFO] Syncing partitions..."

trino --server $TRINO_HOST:$TRINO_PORT --execute "
    CALL hdfs.system.sync_partition_metadata('raw', 'orders', 'ADD');
    CALL hdfs.system.sync_partition_metadata('raw', 'stock', 'ADD');
"

log "[SUCCESS] Partitions synced"

# ============================================================
# STEP 4: Incremental INSERT into Silver tables (NEW DATA ONLY)
# ============================================================
log "[INFO] Updating Silver layer for $TODAY..."

# Silver: order_items (only insert new partition)
trino --server $TRINO_HOST:$TRINO_PORT --execute "
INSERT INTO hdfs.silver.order_items
SELECT 
    o.order_id,
    o.store_id,
    CAST(o.timestamp AS TIMESTAMP) AS order_timestamp,
    item_product_id AS product_id,
    item_quantity AS quantity,
    o.ds
FROM hdfs.raw.orders o
CROSS JOIN UNNEST(o.items) AS t(item_product_id, item_quantity)
WHERE o.ds = '$TODAY'
AND NOT EXISTS (
    SELECT 1 FROM hdfs.silver.order_items oi 
    WHERE oi.ds = '$TODAY' LIMIT 1
);
"

# Silver: enriched_stock
trino --server $TRINO_HOST:$TRINO_PORT --execute "
INSERT INTO hdfs.silver.enriched_stock
SELECT 
    s.warehouse_id,
    CAST(s.product_id AS INTEGER) AS product_id,
    p.name AS product_name,
    p.sku,
    p.category,
    CAST(s.available_stock AS INTEGER) AS available_stock,
    CAST(s.reserved_stock AS INTEGER) AS reserved_stock,
    (CAST(s.available_stock AS INTEGER) - CAST(s.reserved_stock AS INTEGER)) AS net_available,
    p.safety_stock,
    CASE 
        WHEN (CAST(s.available_stock AS INTEGER) - CAST(s.reserved_stock AS INTEGER)) < p.safety_stock 
        THEN true ELSE false 
    END AS needs_reorder,
    s.snapshot_date,
    s.ds
FROM hdfs.raw.stock s
JOIN procurement_db.public.products p ON CAST(s.product_id AS INTEGER) = p.product_id
WHERE s.ds = '$TODAY'
AND NOT EXISTS (
    SELECT 1 FROM hdfs.silver.enriched_stock es 
    WHERE es.ds = '$TODAY' LIMIT 1
);
"

# Silver: enriched_orders
trino --server $TRINO_HOST:$TRINO_PORT --execute "
INSERT INTO hdfs.silver.enriched_orders
SELECT 
    o.order_id,
    o.store_id,
    CAST(o.timestamp AS TIMESTAMP) AS order_timestamp,
    item_product_id AS product_id,
    item_quantity AS quantity,
    p.name AS product_name,
    p.sku,
    p.category,
    p.price AS unit_price,
    (item_quantity * COALESCE(p.price, 0)) AS line_total,
    o.ds
FROM hdfs.raw.orders o
CROSS JOIN UNNEST(o.items) AS t(item_product_id, item_quantity)
JOIN procurement_db.public.products p ON item_product_id = p.product_id
WHERE o.ds = '$TODAY'
AND NOT EXISTS (
    SELECT 1 FROM hdfs.silver.enriched_orders eo 
    WHERE eo.ds = '$TODAY' LIMIT 1
);
"

log "[SUCCESS] Silver layer updated"

# ============================================================
# STEP 5: Rebuild Gold tables (aggregations need full refresh)
# ============================================================
log "[INFO] Rebuilding Gold layer..."

# Drop and recreate Gold tables (aggregations change with new data)
trino --server $TRINO_HOST:$TRINO_PORT --execute "
DROP TABLE IF EXISTS hdfs.gold.daily_sales_by_store;
CREATE TABLE hdfs.gold.daily_sales_by_store AS
SELECT ds, store_id, COUNT(DISTINCT order_id) AS total_orders,
       SUM(quantity) AS total_quantity, SUM(line_total) AS total_revenue
FROM hdfs.silver.enriched_orders GROUP BY ds, store_id;

DROP TABLE IF EXISTS hdfs.gold.product_sales_summary;
CREATE TABLE hdfs.gold.product_sales_summary AS
SELECT ds, product_id, product_name, category,
       SUM(quantity) AS total_quantity_sold, SUM(line_total) AS total_revenue,
       COUNT(DISTINCT order_id) AS number_of_orders
FROM hdfs.silver.enriched_orders GROUP BY ds, product_id, product_name, category;

DROP TABLE IF EXISTS hdfs.gold.store_performance;
CREATE TABLE hdfs.gold.store_performance AS
SELECT store_id, COUNT(DISTINCT order_id) AS total_orders,
       COUNT(DISTINCT product_id) AS unique_products_sold,
       SUM(quantity) AS total_items_sold, SUM(line_total) AS total_revenue,
       ROUND(SUM(line_total) / COUNT(DISTINCT order_id), 2) AS avg_order_value
FROM hdfs.silver.enriched_orders GROUP BY store_id;

DROP TABLE IF EXISTS hdfs.gold.inventory_status;
CREATE TABLE hdfs.gold.inventory_status AS
SELECT warehouse_id, COUNT(DISTINCT product_id) AS total_products,
       SUM(available_stock) AS total_available_stock,
       SUM(reserved_stock) AS total_reserved_stock,
       SUM(net_available) AS total_net_available,
       SUM(CASE WHEN needs_reorder = true THEN 1 ELSE 0 END) AS products_needing_reorder
FROM hdfs.silver.enriched_stock GROUP BY warehouse_id;

DROP TABLE IF EXISTS hdfs.gold.reorder_alerts;
CREATE TABLE hdfs.gold.reorder_alerts AS
SELECT s.snapshot_date AS alert_date, s.product_id, s.product_name, s.sku,
       s.warehouse_id, s.available_stock, s.reserved_stock, s.net_available,
       s.safety_stock, (s.safety_stock - s.net_available) AS shortage_amount,
       sup.name AS supplier_name
FROM hdfs.silver.enriched_stock s
JOIN procurement_db.public.products p ON s.product_id = p.product_id
JOIN procurement_db.public.suppliers sup ON p.supplier_id = sup.supplier_id
WHERE s.needs_reorder = true;
"

log "[SUCCESS] Gold layer rebuilt"

# ============================================================
# STEP 6: Log completion
# ============================================================
log "=== Pipeline Complete for $TODAY ==="
log "Summary:"
log "  - Orders processed: $(hdfs dfs -cat /raw/orders/ds=$TODAY/*.json | wc -l)"
log "  - Stock records: $(hdfs dfs -cat /raw/stock/ds=$TODAY/*.csv | wc -l)"

exit 0
