# Big Data Supply Chain Analytics & Demand Forecasting Platform

PySpark + Python + Tableau project covering supplier performance, demand
forecasting, inventory shortage/overstock prediction, warehouse
utilization, transportation performance, seasonality, procurement
planning, and executive reporting.

## 1. Folder Structure

```
supply_chain_analytics/
│
├── data/                          # Raw input CSVs (simulated ERP/WMS/TMS exports)
│   ├── products.csv
│   ├── suppliers.csv
│   ├── warehouses.csv
│   ├── sales.csv                  # 54,875 rows, 2 years daily, has dupes/nulls (for cleaning demo)
│   ├── procurement.csv            # 3,150 purchase orders
│   ├── inventory_snapshots.csv    # 7,875 weekly stock snapshots
│   └── shipments.csv              # 4,002 shipments/deliveries
│
├── scripts/
│   ├── 01_generate_data.py        # Generates the raw CSVs above
│   ├── pyspark_pipeline.py        # ⭐ MAIN PRODUCTION PIPELINE (run on Spark)
│   └── pandas_demo_run.py         # Same logic, runs locally with pandas (no cluster needed)
│
├── output/                        # 15 analytical CSVs — feed these into Tableau
└── tableau_ready/                 # Copy of output/, ready to attach as Tableau data sources
```

## 2. How the pipeline works (requirements → code)

| # | Requirement | Where it's done |
|---|---|---|
| 2,4,17 | Process & clean large datasets with Spark DataFrames, scalable pipeline | `pyspark_pipeline.py` STEP 1–2 (dedupe, null handling, casting, partition tuning) |
| 3 | Integrate procurement/inventory/shipment data | STEP 3 (joins into `sales_enriched`, `procurement_enriched`) |
| 5 | Supplier performance by region | STEP 4 → `supplier_performance.csv` |
| 6 | Demand forecasting | STEP 5 → `demand_trend_daily.csv`, `demand_forecast_next_30d.csv` |
| 7 | Shortage / overstock prediction | STEP 6 → `inventory_status.csv`, `inventory_status_summary.csv` |
| 8 | Warehouse utilization & stock movement | STEP 7 → `warehouse_utilization.csv`, `warehouse_stock_movement.csv` |
| 9 | Transportation & delivery performance | STEP 8 → `transportation_performance.csv` |
| 10 | Seasonal demand patterns | STEP 9 → `seasonal_demand_monthly.csv`, `seasonal_demand_by_category.csv`, `seasonal_demand_by_weekday.csv` |
| 11,12 | Procurement planning + replenishment optimization | STEP 10 → `procurement_planning_report.csv`, `replenishment_schedule.csv` |
| 18 | Daily operational monitoring | STEP 11 → `daily_operations_kpi.csv` |
| 16 | Executive forecasting report | STEP 12 → `executive_summary.csv` |
| 13–15,19,20 | Tableau dashboards, KPI visuals, recommendations | Section 4 below (Tableau) |

## 3. How to run

### Option A — Real PySpark (recommended for actual "big data" volumes)
```bash
pip install pyspark
cd supply_chain_analytics
python scripts/01_generate_data.py          # or point DATA_DIR to your real ERP exports
spark-submit scripts/pyspark_pipeline.py
```
Swap in your real data by replacing the CSVs in `data/` with the same
column names, or point `DATA_DIR` to S3 / HDFS / ADLS paths — the code
is unchanged since Spark reads paths uniformly.

### Option B — Quick local demo (no Spark install needed)
```bash
python scripts/pandas_demo_run.py
```
This produces the exact same 15 output files (same column names/logic)
so you can build/test your Tableau dashboards immediately, then swap the
data source to the real Spark output later without touching the workbook.

## 4. Building the Tableau Dashboards (Requirements 13–16, 19, 20)

Open Tableau Desktop → **Connect → Text File** → select each CSV in
`tableau_ready/`. Recommended dashboards:

### Dashboard 1 — Executive Overview (Req 16, 20)
- **Data source:** `executive_summary.csv`, `daily_operations_kpi.csv`
- KPI cards: Total Revenue, Total Units Sold, Avg Supplier On-Time %,
  Avg Transport On-Time %, Shortage-Risk Count, Overstock-Risk Count
- Line chart: `daily_operations_kpi` → revenue & units_sold trend by date
- Add a **Recommendations** text box driven by thresholds (e.g. "X
  products need immediate reorder — see Procurement tab")

### Dashboard 2 — Supplier Performance (Req 5, 15)
- **Data source:** `supplier_performance.csv`
- Bar chart: `on_time_delivery_pct` by `supplier_name`, colored by `region`
- Scatter plot: `avg_unit_cost` (x) vs `on_time_delivery_pct` (y), size =
  `total_units_ordered` → instantly shows cost vs. delivery efficiency trade-off
- Filter: `region`, `reliability_tier`

### Dashboard 3 — Demand Forecasting & Seasonality (Req 6, 10)
- **Data source:** `demand_trend_daily.csv`, `demand_forecast_next_30d.csv`,
  `seasonal_demand_monthly.csv`
- Line chart: actual daily units + `ma_7day` + `ma_30day` overlay, per product (filter)
- Bar chart: `seasonal_demand_monthly` → total_units by month, colored by year
- Heatmap: `seasonal_demand_by_category` → category (rows) x month (columns)

### Dashboard 4 — Inventory Health (Req 7, 11, 12)
- **Data source:** `inventory_status.csv`, `procurement_planning_report.csv`,
  `replenishment_schedule.csv`
- Traffic-light table: `status` (SHORTAGE_RISK=red, OVERSTOCK_RISK=orange,
  HEALTHY=green) by product/warehouse
- Bar chart: `recommended_order_qty` by `priority`
- Table: `replenishment_schedule` with `suggested_order_date` /
  `expected_arrival_date` as a Gantt-style timeline

### Dashboard 5 — Warehouse & Logistics (Req 8, 9, 14)
- **Data source:** `warehouse_utilization.csv`, `warehouse_stock_movement.csv`,
  `transportation_performance.csv`
- Gauge/bar: `utilization_pct` by warehouse over time
- Line chart: `net_movement` (stock in vs out) by warehouse/date
- Bar chart: `on_time_pct` and `avg_cost_per_km` by `carrier`, filter by region

**Tip:** Use Tableau's **Data → Relationships** (not blend) to link tables
on `product_id` / `warehouse_id` / `supplier_id` so filters cross-work
across sheets in one dashboard.

### Exporting for business users (Req 19)
- Tableau: **Dashboard → Export → Image / PDF**, or publish to Tableau
  Server/Public and share the link.
- From code: every `save()` call already writes CSV; add `.to_excel()`
  in `pandas_demo_run.py` (or `df.write.format("com.crealytics.spark.excel")`
  in Spark) if business users specifically want `.xlsx`.

## 5. Notes on scaling to true "big data" volumes
- Replace `coalesce(1)` in `pyspark_pipeline.py` with a higher number
  (or remove it) once data is large — `coalesce(1)` is only used here to
  produce a single tidy CSV for Tableau; on a real cluster you'd write
  partitioned Parquet and let Tableau connect via Spark SQL / Hive instead.
- Point `DATA_DIR` at S3/HDFS and bump `spark.sql.shuffle.partitions`
  appropriately for cluster size.
- Swap the simple moving-average forecast for `Prophet`, `statsmodels`
  ARIMA (via `groupBy().applyInPandas()`), or Spark ML's `GeneralizedLinearRegression`
  for more advanced forecasting if needed.
