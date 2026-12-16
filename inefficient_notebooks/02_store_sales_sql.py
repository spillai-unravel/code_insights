# Databricks notebook source
# MAGIC %md
# MAGIC # Store sales report
# MAGIC Online sales by region and category, and the store calendar report.

# COMMAND ----------

dbutils.widgets.text("catalog", "governance")
dbutils.widgets.text("schema", "code_insights_test")

CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
if not CATALOG or not SCHEMA:
    raise ValueError("Set the 'catalog' and 'schema' widgets")

spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")
# Arvix: Broadcast joins disabled for the whole session
# (removed the overrides that set spark.sql.autoBroadcastJoinThreshold and
#  spark.databricks.adaptive.autoBroadcastJoinThreshold to -1; defaults let the
#  small stores/products/calendar tables be broadcast instead of sort-merge joined)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE sales_enriched AS
# MAGIC SELECT *
# MAGIC FROM sales s
# MAGIC JOIN stores st USING (store_id)
# MAGIC JOIN products p USING (product_id)

# COMMAND ----------

online_by_region = spark.sql("""
    SELECT region, category, sum(net_amount) AS net_sales, count(*) AS sales
    FROM (
        SELECT *, amount * qty * (1 - coalesce(discount_pct, default_discount)) AS net_amount
        FROM sales_enriched
    )
    WHERE channel = 'online'
      AND sale_date >= date'2026-07-01'
      AND region IN ('NORTH', 'WEST')
      AND net_amount > 50
    GROUP BY region, category
""")
online_by_region.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("online_sales_by_region")

# COMMAND ----------

calendar_report = spark.sql("""
    SELECT *
    FROM (
        SELECT e.*, c.*
        FROM sales_enriched e
        JOIN calendar c ON e.sale_date = c.cal_date
    )
    WHERE is_holiday = true
      AND store_name IN ('Store 7', 'Store 42', 'Store 101')
""")
calendar_report.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("holiday_store_sales")
