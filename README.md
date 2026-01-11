# 🏗️ Big Data Procurement Pipeline

A **Data Lakehouse Architecture** for retail analytics using the Medallion Architecture (Bronze → Silver → Gold) with federated queries across HDFS and PostgreSQL.

## 📊 Architecture

```
┌────────────────────────────────────────────────────────────────────┐
│                    DATA LAKEHOUSE ARCHITECTURE                     │
├────────────────────────────────────────────────────────────────────┤
│  ┌──────────────┐   ┌──────────┐   ┌──────────┐   ┌────────────┐  │
│  │ PostgreSQL   │   │  BRONZE  │   │  SILVER  │   │    GOLD    │  │
│  │ (products,   │──▶│  (Raw)   │──▶│ (Cleaned)│──▶│ (Analytics)│  │
│  │  suppliers)  │   └──────────┘   └──────────┘   └────────────┘  │
│  └──────────────┘        ▲                                        │
│  ┌──────────────┐        │                                        │
│  │ HDFS (orders,│────────┘     Query Engine: TRINO                │
│  │  inventory)  │                                                 │
│  └──────────────┘                                                 │
└────────────────────────────────────────────────────────────────────┘
```

## 🛠️ Technology Stack

| Component | Technology | Purpose |
|-----------|------------|---------|
| Storage | HDFS (Hadoop 3.2.1) | Distributed file storage |
| Metadata | Hive Metastore 3.1.3 | Schema management |
| Query Engine | Trino 405 | Federated SQL queries |
| Master Data | PostgreSQL (Neon Cloud) | Products & suppliers |
| Orchestration | Docker Compose | Container management |

## 📁 Project Structure

```
BigData/
├── docker-compose.yml          # Infrastructure
├── data_generation.py          # Data generator (50K orders/day)
├── ingest.sh                   # HDFS ingestion
├── etc/trino/                  # Trino configuration
│   └── catalog/                # Database connectors
├── scripts/
│   ├── incremental_update.bat  # ⭐ Daily automation
│   ├── rebuild_tables.bat      # One-time table setup
│   └── full_ingest.bat         # Initial data load
├── data/                       # Generated JSON/CSV files
└── output/YYYY-MM-DD/          # Exported Gold tables
```

## 🥉🥈🥇 Medallion Layers

| Layer | Tables | Description |
|-------|--------|-------------|
| **Bronze** | `hdfs.raw.orders`, `hdfs.raw.stock` | Raw data from sources |
| **Silver** | `order_items`, `enriched_stock`, `enriched_orders` | Cleaned & joined with products |
| **Gold** | `daily_sales_by_store`, `product_sales_summary`, `store_performance`, `inventory_status`, `reorder_alerts` | Business analytics |

## 🚀 Quick Start

```bash
# 1. Start infrastructure
docker-compose up -d

# 2. Wait 2 minutes, then run initial setup
scripts\full_ingest.bat
scripts\rebuild_tables.bat

# 3. Run daily pipeline
scripts\incremental_update.bat
```

## 🔄 Daily Pipeline Flow

```
1️⃣ Generate TODAY's data (50K orders + inventory)
         ↓
2️⃣ Ingest to HDFS partition (/raw/orders/ds=YYYY-MM-DD)
         ↓
3️⃣ Sync Bronze partitions
         ↓
4️⃣ INSERT into Silver tables (old data preserved)
         ↓
5️⃣ Rebuild Gold aggregations
         ↓
6️⃣ Export to output/YYYY-MM-DD/ (CSV + JSON)
```

## 📊 Sample Queries

```sql
-- Federated query: Revenue by supplier (HDFS + PostgreSQL)
SELECT sup.name, SUM(eo.line_total) AS revenue
FROM hdfs.silver.enriched_orders eo
JOIN procurement_db.public.products p ON eo.product_id = p.product_id
JOIN procurement_db.public.suppliers sup ON p.supplier_id = sup.supplier_id
GROUP BY sup.name ORDER BY revenue DESC;

-- Daily sales trend
SELECT ds, SUM(total_revenue) FROM hdfs.gold.daily_sales_by_store GROUP BY ds;

-- Products needing reorder
SELECT product_name, warehouse_id, net_available FROM hdfs.gold.reorder_alerts;
```

## 🔧 Troubleshooting

| Issue | Solution |
|-------|----------|
| HDFS data lost | Use `docker-compose stop/start`, NOT `down -v` |
| Tables not found | Run `scripts\rebuild_tables.bat` |
| Trino connection refused | Wait 2 minutes after startup |

## 📈 Business Questions Answered

- Which products need reordering? → `gold.reorder_alerts`
- What are today's sales by store? → `gold.daily_sales_by_store`
- Which products sell best? → `gold.product_sales_summary`
- How do stores compare? → `gold.store_performance`

---

**Author**: [Your Name] | **Course**: Big Data Analytics | **Date**: January 2026
