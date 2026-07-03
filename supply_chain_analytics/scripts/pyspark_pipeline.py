"""
pyspark_pipeline.py
====================
Big Data Supply Chain Analytics & Demand Forecasting Platform
---------------------------------------------------------------
Run with:  python pyspark_pipeline.py
"""

import os
import sys
import pathlib

# ---- Windows-specific fixes (safe no-ops on Mac/Linux) ----
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
if os.name == "nt":
    os.environ["HADOOP_HOME"] = "C:\\hadoop"
    os.environ["PATH"] = os.environ["PATH"] + ";C:\\hadoop\\bin"

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

BASE_DIR = pathlib.Path(__file__).resolve().parent.parent
DATA_DIR = str(BASE_DIR / "data")
OUT_DIR = str(BASE_DIR / "output")
os.makedirs(OUT_DIR, exist_ok=True)

spark = (
    SparkSession.builder
    .appName("SupplyChainAnalyticsPlatform")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")


def save(df, name):
    path = f"{OUT_DIR}/{name}.csv"
    pdf = df.toPandas()
    pdf.to_csv(path, index=False)
    print(f"  -> wrote {name}.csv ({len(pdf):,} rows)")


print("STEP 1: Loading raw CSVs...")
products = spark.read.csv(f"{DATA_DIR}/products.csv", header=True, inferSchema=True)
suppliers = spark.read.csv(f"{DATA_DIR}/suppliers.csv", header=True, inferSchema=True)
warehouses = spark.read.csv(f"{DATA_DIR}/warehouses.csv", header=True, inferSchema=True)
sales_raw = spark.read.csv(f"{DATA_DIR}/sales.csv", header=True, inferSchema=True)
procurement = spark.read.csv(f"{DATA_DIR}/procurement.csv", header=True, inferSchema=True)
inventory = spark.read.csv(f"{DATA_DIR}/inventory_snapshots.csv", header=True, inferSchema=True)
shipments = spark.read.csv(f"{DATA_DIR}/shipments.csv", header=True, inferSchema=True)

print("STEP 2: Cleaning & transforming...")
sales = (
    sales_raw
    .dropDuplicates(["sale_id"])
    .na.fill({"units_sold": 0, "revenue": 0.0})
    .withColumn("date", F.to_date("date"))
    .withColumn("units_sold", F.col("units_sold").cast("int"))
    .withColumn("revenue", F.col("revenue").cast(DoubleType()))
    .filter(F.col("units_sold") >= 0)
    .withColumn("year", F.year("date"))
    .withColumn("month", F.month("date"))
    .withColumn("quarter", F.quarter("date"))
    .withColumn("day_of_week", F.date_format("date", "EEEE"))
)

procurement = (
    procurement.dropDuplicates(["po_id"])
    .withColumn("date", F.to_date("date"))
    .na.drop(subset=["supplier_id", "product_id", "warehouse_id"])
)

inventory = (
    inventory.dropDuplicates()
    .withColumn("snapshot_date", F.to_date("snapshot_date"))
)

shipments = (
    shipments.dropDuplicates(["shipment_id"])
    .withColumn("ship_date", F.to_date("ship_date"))
    .withColumn("delivery_date", F.to_date("delivery_date"))
)

sales.cache()
procurement.cache()
inventory.cache()
shipments.cache()

print("STEP 3: Integrating datasets...")
sales_enriched = (
    sales.join(products, "product_id", "left")
         .join(warehouses, "warehouse_id", "left")
)

procurement_enriched = (
    procurement.join(suppliers, "supplier_id", "left")
               .join(products.withColumnRenamed("unit_cost", "catalog_unit_cost"), "product_id", "left")
               .join(warehouses.withColumnRenamed("region", "warehouse_region"), "warehouse_id", "left")
)

print("STEP 4: Supplier performance analysis...")
supplier_perf = (
    procurement_enriched.groupBy("supplier_id", "supplier_name", "region", "reliability_tier")
    .agg(
        F.count("po_id").alias("total_orders"),
        F.round(F.avg("lead_time_days"), 2).alias("avg_lead_time_days"),
        F.round(F.avg("on_time_flag") * 100, 2).alias("on_time_delivery_pct"),
        F.round(F.avg("unit_cost"), 2).alias("avg_unit_cost"),
        F.sum("order_qty").alias("total_units_ordered"),
    )
    .orderBy(F.desc("on_time_delivery_pct"))
)
save(supplier_perf, "supplier_performance")

print("STEP 5: Demand forecasting...")
daily_demand = (
    sales.groupBy("product_id", "date")
    .agg(F.sum("units_sold").alias("daily_units"))
)

w7 = Window.partitionBy("product_id").orderBy("date").rowsBetween(-6, 0)
w30 = Window.partitionBy("product_id").orderBy("date").rowsBetween(-29, 0)

demand_trend = (
    daily_demand
    .withColumn("ma_7day", F.round(F.avg("daily_units").over(w7), 2))
    .withColumn("ma_30day", F.round(F.avg("daily_units").over(w30), 2))
)

latest = (
    demand_trend.withColumn(
        "rn", F.row_number().over(Window.partitionBy("product_id").orderBy(F.desc("date")))
    )
    .filter(F.col("rn") == 1)
    .withColumn("momentum", F.round(F.col("ma_7day") / F.col("ma_30day"), 3))
    .withColumn("forecast_next_30d_daily_avg",
                F.round(F.col("ma_30day") * F.col("momentum"), 2))
    .withColumn("forecast_next_30d_total",
                F.round(F.col("forecast_next_30d_daily_avg") * 30, 0))
    .select("product_id", "date", "ma_7day", "ma_30day", "momentum",
            "forecast_next_30d_daily_avg", "forecast_next_30d_total")
)
save(demand_trend.join(products.select("product_id", "product_name"), "product_id"),
     "demand_trend_daily")
save(latest.join(products.select("product_id", "product_name", "category"), "product_id"),
     "demand_forecast_next_30d")

print("STEP 6: Shortage / overstock detection...")
inv_status = (
    inventory
    .withColumn(
        "status",
        F.when(F.col("stock_on_hand") <= F.col("reorder_point"), "SHORTAGE_RISK")
         .when(F.col("stock_on_hand") >= F.col("max_capacity") * 0.9, "OVERSTOCK_RISK")
         .otherwise("HEALTHY")
    )
    .withColumn("capacity_utilization_pct",
                F.round(F.col("stock_on_hand") / F.col("max_capacity") * 100, 2))
    .join(products.select("product_id", "product_name"), "product_id")
    .join(warehouses.select("warehouse_id", "warehouse_name", "region"), "warehouse_id")
)
save(inv_status, "inventory_status")

inv_summary = (
    inv_status.groupBy("snapshot_date", "status").count().orderBy("snapshot_date")
)
save(inv_summary, "inventory_status_summary")

print("STEP 7: Warehouse utilization...")
warehouse_util = (
    inv_status.groupBy("warehouse_id", "warehouse_name", "region", "snapshot_date")
    .agg(
        F.sum("stock_on_hand").alias("total_stock"),
        F.sum("max_capacity").alias("total_capacity"),
    )
    .withColumn("utilization_pct", F.round(F.col("total_stock") / F.col("total_capacity") * 100, 2))
    .orderBy("warehouse_id", "snapshot_date")
)
save(warehouse_util, "warehouse_utilization")

stock_movement = (
    procurement_enriched.groupBy("warehouse_id", "date").agg(F.sum("order_qty").alias("stock_in"))
    .join(
        sales_enriched.groupBy("warehouse_id", "date").agg(F.sum("units_sold").alias("stock_out")),
        ["warehouse_id", "date"], "outer"
    )
    .na.fill(0)
    .withColumn("net_movement", F.col("stock_in") - F.col("stock_out"))
    .orderBy("warehouse_id", "date")
)
save(stock_movement, "warehouse_stock_movement")

print("STEP 8: Transportation & delivery performance...")
transport_perf = (
    shipments.join(warehouses, "warehouse_id", "left")
    .groupBy("carrier", "region", "destination_region")
    .agg(
        F.count("shipment_id").alias("total_shipments"),
        F.round(F.avg("transit_days"), 2).alias("avg_transit_days"),
        F.round(F.avg("on_time_flag") * 100, 2).alias("on_time_pct"),
        F.round(F.avg("cost"), 2).alias("avg_cost"),
        F.round(F.avg(F.col("cost") / F.col("distance_km")), 3).alias("avg_cost_per_km"),
    )
    .orderBy(F.desc("on_time_pct"))
)
save(transport_perf, "transportation_performance")

print("STEP 9: Seasonal demand patterns...")
seasonal_monthly = (
    sales.groupBy("year", "month")
    .agg(F.sum("units_sold").alias("total_units"), F.sum("revenue").alias("total_revenue"))
    .orderBy("year", "month")
)
save(seasonal_monthly, "seasonal_demand_monthly")

seasonal_by_category = (
    sales_enriched.groupBy("category", "month")
    .agg(F.sum("units_sold").alias("total_units"))
    .orderBy("category", "month")
)
save(seasonal_by_category, "seasonal_demand_by_category")

seasonal_dow = (
    sales.groupBy("day_of_week")
    .agg(F.sum("units_sold").alias("total_units"))
)
save(seasonal_dow, "seasonal_demand_by_weekday")

print("STEP 10: Procurement planning & replenishment optimization...")
latest_inv = (
    inv_status.withColumn(
        "rn", F.row_number().over(
            Window.partitionBy("product_id", "warehouse_id").orderBy(F.desc("snapshot_date"))
        )
    ).filter(F.col("rn") == 1)
)

procurement_plan = (
    latest_inv.join(latest.select("product_id", "forecast_next_30d_total"), "product_id", "left")
    .withColumn(
        "recommended_order_qty",
        F.greatest(
            F.lit(0),
            F.round(F.col("forecast_next_30d_total") + F.col("safety_stock") - F.col("stock_on_hand"), 0)
        )
    )
    .withColumn(
        "priority",
        F.when(F.col("status") == "SHORTAGE_RISK", "HIGH")
         .when(F.col("recommended_order_qty") > 0, "MEDIUM")
         .otherwise("LOW")
    )
    .select("product_id", "product_name", "warehouse_id", "warehouse_name", "region",
            "stock_on_hand", "reorder_point", "safety_stock", "forecast_next_30d_total",
            "recommended_order_qty", "status", "priority")
    .orderBy(F.desc("priority"), F.desc("recommended_order_qty"))
)
save(procurement_plan, "procurement_planning_report")

avg_lead = (
    procurement.groupBy("product_id").agg(F.round(F.avg("lead_time_days"), 1).alias("avg_lead_time_days"))
)
replenishment_schedule = (
    procurement_plan.filter(F.col("recommended_order_qty") > 0)
    .join(avg_lead, "product_id", "left")
    .withColumn("suggested_order_date", F.current_date())
    .withColumn("expected_arrival_date",
                F.expr("date_add(suggested_order_date, cast(avg_lead_time_days as int))"))
    .select("product_id", "product_name", "warehouse_id", "warehouse_name",
            "recommended_order_qty", "avg_lead_time_days",
            "suggested_order_date", "expected_arrival_date", "priority")
)
save(replenishment_schedule, "replenishment_schedule")

print("STEP 11: Daily operational KPIs...")
daily_ops = (
    sales.groupBy("date")
    .agg(F.sum("units_sold").alias("units_sold"), F.round(F.sum("revenue"), 2).alias("revenue"))
    .join(
        procurement.groupBy("date").agg(F.count("po_id").alias("po_count"),
                                         F.sum("order_qty").alias("units_ordered")),
        "date", "left"
    )
    .join(
        shipments.groupBy("ship_date").agg(
            F.count("shipment_id").alias("shipments"),
            F.round(F.avg("on_time_flag") * 100, 2).alias("on_time_pct")
        ).withColumnRenamed("ship_date", "date"),
        "date", "left"
    )
    .na.fill(0)
    .orderBy("date")
)
save(daily_ops, "daily_operations_kpi")

print("STEP 12: Executive summary...")
import pandas as pd
exec_summary_pdf = pd.DataFrame({
    "metric": ["Total Revenue (2yr)", "Total Units Sold", "Avg Supplier On-Time %",
               "Avg Transport On-Time %", "Products at Shortage Risk (latest)",
               "Products at Overstock Risk (latest)", "High Priority Replenishments"],
    "value": [
        str(round(sales.agg(F.sum("revenue")).first()[0], 2)),
        str(sales.agg(F.sum("units_sold")).first()[0]),
        str(supplier_perf.agg(F.round(F.avg("on_time_delivery_pct"), 2)).first()[0]),
        str(transport_perf.agg(F.round(F.avg("on_time_pct"), 2)).first()[0]),
        str(latest_inv.filter(F.col("status") == "SHORTAGE_RISK").count()),
        str(latest_inv.filter(F.col("status") == "OVERSTOCK_RISK").count()),
        str(replenishment_schedule.filter(F.col("priority") == "HIGH").count()),
    ]
})
exec_summary_pdf.to_csv(f"{OUT_DIR}/executive_summary.csv", index=False)
print(f"  -> wrote executive_summary.csv ({len(exec_summary_pdf)} rows)")

print("\nPipeline complete. All Tableau-ready CSVs are in:", OUT_DIR)
spark.stop()