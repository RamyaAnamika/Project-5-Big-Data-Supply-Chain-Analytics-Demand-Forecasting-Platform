"""
pandas_demo_run.py
-------------------
Executes the SAME analytical logic as pyspark_pipeline.py, but using
pandas so we can produce real sample output right now (no Spark cluster
needed for this demo). Column names / report names match 1:1 with the
PySpark version -> when you run pyspark_pipeline.py on your cluster with
full-scale data, the Tableau dashboards built against these files will
keep working unchanged.
"""
import pandas as pd
import numpy as np
import os

import pathlib
BASE_DIR = pathlib.Path(__file__).resolve().parent.parent
DATA_DIR = str(BASE_DIR / "data")
OUT_DIR = str(BASE_DIR / "output")
os.makedirs(OUT_DIR, exist_ok=True)

def save(df, name):
    path = f"{OUT_DIR}/{name}.csv"
    df.to_csv(path, index=False)
    print(f"  -> wrote {name}.csv ({len(df):,} rows)")

# STEP 1: LOAD
products = pd.read_csv(f"{DATA_DIR}/products.csv")
suppliers = pd.read_csv(f"{DATA_DIR}/suppliers.csv")
warehouses = pd.read_csv(f"{DATA_DIR}/warehouses.csv")
sales = pd.read_csv(f"{DATA_DIR}/sales.csv", parse_dates=["date"])
procurement = pd.read_csv(f"{DATA_DIR}/procurement.csv", parse_dates=["date"])
inventory = pd.read_csv(f"{DATA_DIR}/inventory_snapshots.csv", parse_dates=["snapshot_date"])
shipments = pd.read_csv(f"{DATA_DIR}/shipments.csv", parse_dates=["ship_date", "delivery_date"])

# STEP 2: CLEAN
sales = sales.drop_duplicates(subset=["sale_id"])
sales["units_sold"] = sales["units_sold"].fillna(0).astype(int)
sales["revenue"] = sales["revenue"].fillna(0.0)
sales = sales[sales["units_sold"] >= 0]
sales["year"] = sales["date"].dt.year
sales["month"] = sales["date"].dt.month
sales["quarter"] = sales["date"].dt.quarter
sales["day_of_week"] = sales["date"].dt.day_name()

procurement = procurement.drop_duplicates(subset=["po_id"]).dropna(
    subset=["supplier_id", "product_id", "warehouse_id"])
inventory = inventory.drop_duplicates()
shipments = shipments.drop_duplicates(subset=["shipment_id"])

# STEP 3: INTEGRATE
sales_enriched = sales.merge(products, on="product_id", how="left").merge(warehouses, on="warehouse_id", how="left")
procurement_enriched = (procurement.merge(suppliers, on="supplier_id", how="left")
                         .merge(products.rename(columns={"unit_cost": "catalog_unit_cost"}),
                                on="product_id", how="left")
                         .merge(warehouses.rename(columns={"region": "warehouse_region"}),
                                on="warehouse_id", how="left"))

# STEP 4: SUPPLIER PERFORMANCE
supplier_perf = (procurement_enriched.groupby(["supplier_id", "supplier_name", "region", "reliability_tier"])
    .agg(total_orders=("po_id", "count"),
         avg_lead_time_days=("lead_time_days", "mean"),
         on_time_delivery_pct=("on_time_flag", lambda x: round(x.mean()*100, 2)),
         avg_unit_cost=("unit_cost", "mean"),
         total_units_ordered=("order_qty", "sum"))
    .reset_index())
supplier_perf["avg_lead_time_days"] = supplier_perf["avg_lead_time_days"].round(2)
supplier_perf["avg_unit_cost"] = supplier_perf["avg_unit_cost"].round(2)
supplier_perf = supplier_perf.sort_values("on_time_delivery_pct", ascending=False)
save(supplier_perf, "supplier_performance")

# STEP 5: DEMAND FORECASTING (7d/30d MA + momentum-based 30-day forecast)
daily_demand = sales.groupby(["product_id", "date"])["units_sold"].sum().reset_index()
daily_demand = daily_demand.sort_values(["product_id", "date"])
daily_demand["ma_7day"] = daily_demand.groupby("product_id")["units_sold"].transform(
    lambda x: x.rolling(7, min_periods=1).mean().round(2))
daily_demand["ma_30day"] = daily_demand.groupby("product_id")["units_sold"].transform(
    lambda x: x.rolling(30, min_periods=1).mean().round(2))
demand_trend = daily_demand.merge(products[["product_id", "product_name"]], on="product_id", how="left")
save(demand_trend, "demand_trend_daily")

latest = daily_demand.sort_values("date").groupby("product_id").tail(1).copy()
latest["momentum"] = (latest["ma_7day"] / latest["ma_30day"]).round(3)
latest["forecast_next_30d_daily_avg"] = (latest["ma_30day"] * latest["momentum"]).round(2)
latest["forecast_next_30d_total"] = (latest["forecast_next_30d_daily_avg"] * 30).round(0)
latest = latest.merge(products[["product_id", "product_name", "category"]], on="product_id", how="left")
save(latest[["product_id", "product_name", "category", "date", "ma_7day", "ma_30day",
             "momentum", "forecast_next_30d_daily_avg", "forecast_next_30d_total"]],
     "demand_forecast_next_30d")

# STEP 6: SHORTAGE / OVERSTOCK
inv_status = inventory.copy()
inv_status["status"] = np.select(
    [inv_status["stock_on_hand"] <= inv_status["reorder_point"],
     inv_status["stock_on_hand"] >= inv_status["max_capacity"] * 0.9],
    ["SHORTAGE_RISK", "OVERSTOCK_RISK"], default="HEALTHY")
inv_status["capacity_utilization_pct"] = (inv_status["stock_on_hand"] / inv_status["max_capacity"] * 100).round(2)
inv_status = inv_status.merge(products[["product_id", "product_name"]], on="product_id", how="left")
inv_status = inv_status.merge(warehouses[["warehouse_id", "warehouse_name", "region"]], on="warehouse_id", how="left")
save(inv_status, "inventory_status")

inv_summary = inv_status.groupby(["snapshot_date", "status"]).size().reset_index(name="count")
save(inv_summary, "inventory_status_summary")

# STEP 7: WAREHOUSE UTILIZATION & STOCK MOVEMENT
warehouse_util = (inv_status.groupby(["warehouse_id", "warehouse_name", "region", "snapshot_date"])
    .agg(total_stock=("stock_on_hand", "sum"), total_capacity=("max_capacity", "sum")).reset_index())
warehouse_util["utilization_pct"] = (warehouse_util["total_stock"] / warehouse_util["total_capacity"] * 100).round(2)
save(warehouse_util, "warehouse_utilization")

stock_in = procurement_enriched.groupby(["warehouse_id", "date"])["order_qty"].sum().reset_index(name="stock_in")
stock_out = sales_enriched.groupby(["warehouse_id", "date"])["units_sold"].sum().reset_index(name="stock_out")
stock_movement = stock_in.merge(stock_out, on=["warehouse_id", "date"], how="outer").fillna(0)
stock_movement["net_movement"] = stock_movement["stock_in"] - stock_movement["stock_out"]
stock_movement = stock_movement.sort_values(["warehouse_id", "date"])
save(stock_movement, "warehouse_stock_movement")

# STEP 8: TRANSPORTATION & DELIVERY PERFORMANCE
ship_wh = shipments.merge(warehouses, on="warehouse_id", how="left")
ship_wh["cost_per_km"] = ship_wh["cost"] / ship_wh["distance_km"]
transport_perf = (ship_wh.groupby(["carrier", "region", "destination_region"])
    .agg(total_shipments=("shipment_id", "count"),
         avg_transit_days=("transit_days", "mean"),
         on_time_pct=("on_time_flag", lambda x: round(x.mean()*100, 2)),
         avg_cost=("cost", "mean"),
         avg_cost_per_km=("cost_per_km", "mean")).reset_index())
for c in ["avg_transit_days", "avg_cost", "avg_cost_per_km"]:
    transport_perf[c] = transport_perf[c].round(2 if c != "avg_cost_per_km" else 3)
transport_perf = transport_perf.sort_values("on_time_pct", ascending=False)
save(transport_perf, "transportation_performance")

# STEP 9: SEASONAL DEMAND PATTERNS
seasonal_monthly = sales.groupby(["year", "month"]).agg(
    total_units=("units_sold", "sum"), total_revenue=("revenue", "sum")).reset_index()
save(seasonal_monthly, "seasonal_demand_monthly")

seasonal_by_category = sales_enriched.groupby(["category", "month"])["units_sold"].sum().reset_index(name="total_units")
save(seasonal_by_category, "seasonal_demand_by_category")

seasonal_dow = sales.groupby("day_of_week")["units_sold"].sum().reset_index(name="total_units")
save(seasonal_dow, "seasonal_demand_by_weekday")

# STEP 10: PROCUREMENT PLANNING + REPLENISHMENT SCHEDULE
latest_inv = inv_status.sort_values("snapshot_date").groupby(["product_id", "warehouse_id"]).tail(1)
procurement_plan = latest_inv.merge(
    latest[["product_id", "forecast_next_30d_total"]], on="product_id", how="left")
procurement_plan["recommended_order_qty"] = (
    procurement_plan["forecast_next_30d_total"] + procurement_plan["safety_stock"] - procurement_plan["stock_on_hand"]
).clip(lower=0).round(0)
procurement_plan["priority"] = np.select(
    [procurement_plan["status"] == "SHORTAGE_RISK", procurement_plan["recommended_order_qty"] > 0],
    ["HIGH", "MEDIUM"], default="LOW")
procurement_plan = procurement_plan[["product_id", "product_name", "warehouse_id", "warehouse_name", "region",
    "stock_on_hand", "reorder_point", "safety_stock", "forecast_next_30d_total",
    "recommended_order_qty", "status", "priority"]].sort_values(["priority", "recommended_order_qty"], ascending=[True, False])
save(procurement_plan, "procurement_planning_report")

avg_lead = procurement.groupby("product_id")["lead_time_days"].mean().round(1).reset_index(name="avg_lead_time_days")
replenishment_schedule = procurement_plan[procurement_plan["recommended_order_qty"] > 0].merge(
    avg_lead, on="product_id", how="left")
today = pd.Timestamp.today().normalize()
replenishment_schedule["suggested_order_date"] = today.date()
replenishment_schedule["expected_arrival_date"] = (
    today + pd.to_timedelta(replenishment_schedule["avg_lead_time_days"], unit="D")).dt.date
replenishment_schedule = replenishment_schedule[["product_id", "product_name", "warehouse_id", "warehouse_name",
    "recommended_order_qty", "avg_lead_time_days", "suggested_order_date", "expected_arrival_date", "priority"]]
save(replenishment_schedule, "replenishment_schedule")

# STEP 11: DAILY OPERATIONAL MONITORING
daily_sales = sales.groupby("date").agg(units_sold=("units_sold", "sum"), revenue=("revenue", "sum")).reset_index()
daily_po = procurement.groupby("date").agg(po_count=("po_id", "count"), units_ordered=("order_qty", "sum")).reset_index()
daily_ship = shipments.groupby("ship_date").agg(
    shipments=("shipment_id", "count"), on_time_pct=("on_time_flag", lambda x: round(x.mean()*100, 2))
).reset_index().rename(columns={"ship_date": "date"})
daily_ops = daily_sales.merge(daily_po, on="date", how="left").merge(daily_ship, on="date", how="left").fillna(0)
daily_ops = daily_ops.sort_values("date")
save(daily_ops, "daily_operations_kpi")

# STEP 12: EXECUTIVE SUMMARY
exec_summary = pd.DataFrame({
    "metric": ["Total Revenue (2yr)", "Total Units Sold", "Avg Supplier On-Time %",
               "Avg Transport On-Time %", "Products at Shortage Risk (latest)",
               "Products at Overstock Risk (latest)", "High Priority Replenishments"],
    "value": [
        round(sales["revenue"].sum(), 2),
        int(sales["units_sold"].sum()),
        round(supplier_perf["on_time_delivery_pct"].mean(), 2),
        round(transport_perf["on_time_pct"].mean(), 2),
        int((latest_inv["status"] == "SHORTAGE_RISK").sum()),
        int((latest_inv["status"] == "OVERSTOCK_RISK").sum()),
        int((replenishment_schedule["priority"] == "HIGH").sum()),
    ]
})
save(exec_summary, "executive_summary")

print("\nDemo run complete. Files are in:", OUT_DIR)
