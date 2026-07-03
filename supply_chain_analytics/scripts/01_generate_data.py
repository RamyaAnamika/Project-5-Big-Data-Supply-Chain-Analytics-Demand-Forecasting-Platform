"""
01_generate_data.py
--------------------
Generates realistic synthetic CSV datasets for the Supply Chain Analytics
platform:
    products.csv
    suppliers.csv
    warehouses.csv
    sales.csv
    procurement.csv
    inventory_snapshots.csv
    shipments.csv

In production these would be real exports from ERP / WMS / TMS systems.
Here we simulate 2 years of daily activity across 15 products, 5 warehouses
(regions) and 8 suppliers, with seasonality, random noise, occasional
stockouts and late deliveries baked in so the analytics later have
something real to detect.
"""

import numpy as np
import pandas as pd
from datetime import datetime, timedelta

np.random.seed(42)

import pathlib
BASE_DIR = pathlib.Path(__file__).resolve().parent.parent
OUT_DIR = str(BASE_DIR / "data")

# ----------------------------------------------------------------------
# 1. Master data: Products, Suppliers, Warehouses
# ----------------------------------------------------------------------
categories = ["Electronics", "Apparel", "Grocery", "Home & Kitchen", "Toys"]
products = pd.DataFrame({
    "product_id": [f"P{str(i).zfill(3)}" for i in range(1, 16)],
    "product_name": [f"Product {i}" for i in range(1, 16)],
    "category": np.random.choice(categories, 15),
    "unit_cost": np.round(np.random.uniform(5, 250, 15), 2),
})
products["unit_price"] = np.round(products["unit_cost"] * np.random.uniform(1.3, 1.9, 15), 2)
products.to_csv(f"{OUT_DIR}/products.csv", index=False)

regions = ["North", "South", "East", "West", "Central"]
warehouses = pd.DataFrame({
    "warehouse_id": [f"W{str(i).zfill(2)}" for i in range(1, 6)],
    "warehouse_name": [f"{r} Distribution Center" for r in regions],
    "region": regions,
    "capacity_units": np.random.randint(8000, 20000, 5),
})
warehouses.to_csv(f"{OUT_DIR}/warehouses.csv", index=False)

supplier_regions = ["North", "South", "East", "West", "Central", "North", "South", "East"]
suppliers = pd.DataFrame({
    "supplier_id": [f"S{str(i).zfill(2)}" for i in range(1, 9)],
    "supplier_name": [f"Supplier {chr(64+i)}" for i in range(1, 9)],
    "region": supplier_regions,
    "country": np.random.choice(["India", "China", "Vietnam", "USA", "Germany"], 8),
    "reliability_tier": np.random.choice(["A", "B", "C"], 8, p=[0.4, 0.4, 0.2]),
})
suppliers.to_csv(f"{OUT_DIR}/suppliers.csv", index=False)

# ----------------------------------------------------------------------
# 2. Sales data (2 years, daily, per product x warehouse) with seasonality
# ----------------------------------------------------------------------
start_date = datetime(2024, 1, 1)
end_date = datetime(2025, 12, 31)
dates = pd.date_range(start_date, end_date, freq="D")

sales_rows = []
sale_id = 1
prod_base_demand = {pid: np.random.randint(15, 60) for pid in products["product_id"]}

for d in dates:
    month = d.month
    dow = d.dayofweek
    # seasonality: higher in Oct-Dec (festive/holiday), weekends slightly higher
    season_factor = 1.0
    if month in (10, 11, 12):
        season_factor = 1.45
    elif month in (6, 7):
        season_factor = 0.85
    weekend_factor = 1.2 if dow >= 5 else 1.0

    for _, prow in products.iterrows():
        pid = prow["product_id"]
        for _, wrow in warehouses.iterrows():
            wid = wrow["warehouse_id"]
            base = prod_base_demand[pid] / 5.0  # split across 5 warehouses
            noise = np.random.normal(0, base * 0.25)
            units = max(0, int(base * season_factor * weekend_factor + noise))
            # occasional stockout day -> zero/low sales
            if np.random.rand() < 0.03:
                units = int(units * 0.2)
            revenue = round(units * prow["unit_price"], 2)
            sales_rows.append((sale_id, d.date(), pid, wid, wrow["region"], units, revenue))
            sale_id += 1

sales = pd.DataFrame(sales_rows, columns=[
    "sale_id", "date", "product_id", "warehouse_id", "region", "units_sold", "revenue"
])
# inject a few dirty rows (nulls / duplicates) to be cleaned later
dirty_idx = np.random.choice(sales.index, 200, replace=False)
sales.loc[dirty_idx[:100], "units_sold"] = np.nan
sales.loc[dirty_idx[100:], "revenue"] = np.nan
sales = pd.concat([sales, sales.sample(50, random_state=1)])  # duplicate rows
sales.to_csv(f"{OUT_DIR}/sales.csv", index=False)

# ----------------------------------------------------------------------
# 3. Procurement (purchase orders) - weekly per supplier/product
# ----------------------------------------------------------------------
po_rows = []
po_id = 1
prod_supplier_map = {pid: np.random.choice(suppliers["supplier_id"], 2, replace=False)
                      for pid in products["product_id"]}

for d in pd.date_range(start_date, end_date, freq="7D"):
    for pid, sup_ids in prod_supplier_map.items():
        for sid in sup_ids:
            wid = np.random.choice(warehouses["warehouse_id"])
            unit_cost = float(products.loc[products.product_id == pid, "unit_cost"].iloc[0])
            order_qty = np.random.randint(100, 600)
            tier = suppliers.loc[suppliers.supplier_id == sid, "reliability_tier"].iloc[0]
            base_lead = {"A": 4, "B": 8, "C": 14}[tier]
            lead_time = max(1, int(np.random.normal(base_lead, 2)))
            on_time_prob = {"A": 0.93, "B": 0.78, "C": 0.55}[tier]
            on_time = 1 if np.random.rand() < on_time_prob else 0
            cost_variance = np.random.uniform(-0.05, 0.08)
            actual_unit_cost = round(unit_cost * (1 + cost_variance), 2)
            po_rows.append((po_id, d.date(), sid, pid, wid, order_qty,
                             actual_unit_cost, lead_time, on_time))
            po_id += 1

procurement = pd.DataFrame(po_rows, columns=[
    "po_id", "date", "supplier_id", "product_id", "warehouse_id",
    "order_qty", "unit_cost", "lead_time_days", "on_time_flag"
])
procurement.to_csv(f"{OUT_DIR}/procurement.csv", index=False)

# ----------------------------------------------------------------------
# 4. Inventory snapshots (weekly stock levels per product/warehouse)
# ----------------------------------------------------------------------
inv_rows = []
stock_state = {(pid, wid): np.random.randint(200, 800)
                for pid in products["product_id"] for wid in warehouses["warehouse_id"]}

for d in pd.date_range(start_date, end_date, freq="7D"):
    week_sales = sales[(sales["date"] >= (d - timedelta(days=7)).date()) &
                        (sales["date"] <= d.date())]
    week_sales_agg = week_sales.groupby(["product_id", "warehouse_id"])["units_sold"].sum()
    week_po = procurement[procurement["date"] == d.date()]
    week_po_agg = week_po.groupby(["product_id", "warehouse_id"])["order_qty"].sum()

    for pid in products["product_id"]:
        for wid in warehouses["warehouse_id"]:
            sold = week_sales_agg.get((pid, wid), 0)
            received = week_po_agg.get((pid, wid), 0)
            cur = stock_state[(pid, wid)]
            cur = max(0, cur - (sold if not pd.isna(sold) else 0) + received)
            stock_state[(pid, wid)] = cur
            reorder_point = 150
            safety_stock = 80
            max_capacity = 1000
            inv_rows.append((d.date(), pid, wid, cur, reorder_point, safety_stock, max_capacity))

inventory = pd.DataFrame(inv_rows, columns=[
    "snapshot_date", "product_id", "warehouse_id", "stock_on_hand",
    "reorder_point", "safety_stock", "max_capacity"
])
inventory.to_csv(f"{OUT_DIR}/inventory_snapshots.csv", index=False)

# ----------------------------------------------------------------------
# 5. Shipments (logistics/transportation)
# ----------------------------------------------------------------------
carriers = ["BlueDart", "FedEx", "DHL", "Delhivery", "Ekart"]
ship_rows = []
ship_id = 1
for d in pd.date_range(start_date, end_date, freq="2D"):
    for _ in range(np.random.randint(8, 15)):
        wid = np.random.choice(warehouses["warehouse_id"])
        dest_region = np.random.choice(regions)
        carrier = np.random.choice(carriers)
        distance_km = np.random.randint(50, 2000)
        planned_days = max(1, int(distance_km / 400) + 1)
        transit_days = max(1, int(np.random.normal(planned_days, 1)))
        on_time = 1 if transit_days <= planned_days + 1 else 0
        cost = round(distance_km * np.random.uniform(3.5, 6.5), 2)
        delivery_date = d + timedelta(days=int(transit_days))
        ship_rows.append((ship_id, d.date(), delivery_date.date(), wid, dest_region,
                           carrier, distance_km, transit_days, on_time, cost))
        ship_id += 1

shipments = pd.DataFrame(ship_rows, columns=[
    "shipment_id", "ship_date", "delivery_date", "warehouse_id", "destination_region",
    "carrier", "distance_km", "transit_days", "on_time_flag", "cost"
])
shipments.to_csv(f"{OUT_DIR}/shipments.csv", index=False)

print("Generated datasets:")
for f in ["products", "suppliers", "warehouses", "sales", "procurement",
          "inventory_snapshots", "shipments"]:
    df = pd.read_csv(f"{OUT_DIR}/{f}.csv")
    print(f"  {f}.csv -> {len(df):,} rows")
