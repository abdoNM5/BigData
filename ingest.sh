#!/bin/bash

# ====================================================
# SCRIPT: ingest.sh
# DESCRIPTION: Moves daily procurement data from Local to HDFS
# USAGE: ./ingest.sh [DATE]  (DATE format: YYYY-MM-DD)
#        If no date provided, ingests all available dates
# ====================================================

# 1. Configuration
# ----------------
LOCAL_DATA_DIR="/data"
HDFS_RAW_ROOT="/raw"

ingest_date() {
    local TARGET_DATE=$1
    echo ""
    echo "=========================================="
    echo "[START] Ingesting data for: $TARGET_DATE"
    echo "=========================================="

    ORDER_FILE="$LOCAL_DATA_DIR/orders_$TARGET_DATE.json"
    INVENTORY_FILE="$LOCAL_DATA_DIR/inventory_$TARGET_DATE.csv"

    if [ ! -f "$ORDER_FILE" ]; then
        echo "[SKIP] Order file not found: $ORDER_FILE"
        return 1
    fi

    if [ ! -f "$INVENTORY_FILE" ]; then
        echo "[SKIP] Inventory file not found: $INVENTORY_FILE"
        return 1
    fi

    # Create partitions
    HDFS_ORDER_PATH="$HDFS_RAW_ROOT/orders/ds=$TARGET_DATE"
    HDFS_STOCK_PATH="$HDFS_RAW_ROOT/stock/ds=$TARGET_DATE"

    hdfs dfs -mkdir -p $HDFS_ORDER_PATH
    hdfs dfs -mkdir -p $HDFS_STOCK_PATH

    # Upload Orders
    hdfs dfs -put -f $ORDER_FILE $HDFS_ORDER_PATH/
    if [ $? -eq 0 ]; then
        echo "[SUCCESS] Uploaded orders to: $HDFS_ORDER_PATH"
    else
        echo "[FAIL] Failed to upload orders."
        return 1
    fi

    # Upload Inventory
    hdfs dfs -put -f $INVENTORY_FILE $HDFS_STOCK_PATH/
    if [ $? -eq 0 ]; then
        echo "[SUCCESS] Uploaded inventory to: $HDFS_STOCK_PATH"
    else
        echo "[FAIL] Failed to upload inventory."
        return 1
    fi

    echo "[DONE] Completed ingestion for $TARGET_DATE"
}

# Main execution
if [ -n "$1" ]; then
    # Single date provided as argument
    ingest_date "$1"
else
    # No argument - ingest TODAY only (not all files!)
    TODAY=$(date +%F)
    echo "[INFO] No date specified. Ingesting TODAY's data only: $TODAY"
    ingest_date "$TODAY"
fi

echo ""
echo "============================================"
echo "[COMPLETE] Ingestion finished!"
echo "============================================"
echo ""
echo "Current HDFS partitions:"
hdfs dfs -ls /raw/orders/ 2>/dev/null | tail -10
hdfs dfs -ls /raw/stock/ 2>/dev/null | tail -10