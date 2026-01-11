import json
import csv
import random
import os
import psycopg2
from faker import Faker
from datetime import datetime

# --- CONFIGURATION ---
DATABASE_URL = "postgresql://neondb_owner:npg_6VqjWpLH8kxw@ep-solitary-cherry-a4st8g9y-pooler.us-east-1.aws.neon.tech/neondb?sslmode=require&channel_binding=require"

fake = Faker()
DATE = datetime.now().strftime("%Y-%m-%d")
OUTPUT_DIR = "./data"


os.makedirs(OUTPUT_DIR, exist_ok=True)

def get_real_product_ids():
    """
    Connects to Neon PostgreSQL and fetches the list of actual Product IDs.
    This ensures we only generate orders for products that exist.
    """
    print(f"Connecting to Neon DB...") 
    try:
        # Connect to Neon using the hardcoded URL
        conn = psycopg2.connect(DATABASE_URL)
        cur = conn.cursor()
        
        # Execute Query
        cur.execute("SELECT product_id FROM products;")
        rows = cur.fetchall()
        
        # Extract IDs from the list of tuples: [(1,), (2,)] -> [1, 2]
        product_ids = [row[0] for row in rows]
        
        cur.close()
        conn.close()
        
        if not product_ids:
            print("WARNING: No products found! Did you run the SQL CREATE/INSERT commands in Neon?")
            return []
            
        print(f"Successfully loaded {len(product_ids)} products from Neon PostgreSQL.")
        return product_ids

    except Exception as e:
        print(f"Error connecting to database: {e}")
        return []

def generate_pos_orders(product_ids, target_date=None, num_orders=1000):
    """Generate POS orders - default 1000 orders per day"""
    if target_date is None:
        target_date = DATE
    
    orders = []
    stores = ["STORE_TANGER", "STORE_CASA", "STORE_RABAT", "STORE_FES", "STORE_MARRAKECH"]
    
    # Generate orders with multiple items per order
    for _ in range(num_orders): 
        # Each order can have 1-5 items
        num_items = random.randint(1, 5)
        items = []
        for _ in range(num_items):
            items.append({
                "product_id": random.choice(product_ids),
                "quantity": random.randint(1, 10)
            })
        
        order = {
            "order_id": fake.uuid4(),
            "timestamp": f"{target_date} {fake.time()}",
            "store_id": random.choice(stores),
            "items": items
        }
        orders.append(order)
    
    filename = f"{OUTPUT_DIR}/orders_{target_date}.json"
    # Write as JSON Lines (one JSON object per line) for Trino compatibility
    with open(filename, 'w') as f:
        for order in orders:
            f.write(json.dumps(order) + '\n')
    print(f"Generated {filename} with {num_orders} orders and {sum(len(o['items']) for o in orders)} line items")

def generate_inventory_snapshot(product_ids, target_date=None):
    """Generate inventory snapshot for all products"""
    if target_date is None:
        target_date = DATE
    
    inventory_data = []
    warehouses = ["WH_MAIN", "WH_NORTH", "WH_SOUTH"]
    
    for warehouse in warehouses:
        for pid in product_ids:
            available = random.randint(0, 500)
            reserved = random.randint(0, min(50, available))
            inventory_data.append({
                "warehouse_id": warehouse,
                "product_id": pid,
                "available_stock": available,
                "reserved_stock": reserved,
                "snapshot_date": target_date
            })
    
    filename = f"{OUTPUT_DIR}/inventory_{target_date}.csv"
    with open(filename, 'w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=["warehouse_id", "product_id", "available_stock", "reserved_stock", "snapshot_date"])
        writer.writeheader()
        writer.writerows(inventory_data)
    print(f"Generated {filename} with {len(inventory_data)} inventory records")

# --- MAIN EXECUTION ---
if __name__ == "__main__":
    import sys
    
    # 1. Determine target date (today or from command line argument)
    if len(sys.argv) > 1:
        target_date = sys.argv[1]  # Use date from command line: python data_generation.py 2026-01-05
    else:
        target_date = DATE  # Use today's date
    
    # 2. Check if data already exists for this date
    orders_file = f"{OUTPUT_DIR}/orders_{target_date}.json"
    inventory_file = f"{OUTPUT_DIR}/inventory_{target_date}.csv"
    
    if os.path.exists(orders_file) and os.path.exists(inventory_file):
        print(f"⚠️  Data for {target_date} already exists!")
        print(f"   - {orders_file}")
        print(f"   - {inventory_file}")
        response = input("Do you want to regenerate? (y/N): ").strip().lower()
        if response != 'y':
            print("Skipping generation. Use existing data.")
            sys.exit(0)
    
    # 3. Fetch the REAL IDs from your database
    real_product_ids = get_real_product_ids()
    
    if real_product_ids:
        # 4. Generate data for TODAY ONLY
        num_orders = 50000  # 50K orders for today
        
        print(f"\n--- Generating data for {target_date} ONLY ---")
        generate_pos_orders(real_product_ids, target_date, num_orders)
        generate_inventory_snapshot(real_product_ids, target_date)
        
        print(f"\n✅ Generated data for {target_date}!")
        print(f"📊 Total orders: {num_orders:,}")
    else:
        print("Stopping generation because no products were found.")