# Databricks notebook source
# MAGIC %md
# MAGIC # Regional sales rollup
# MAGIC Sales lines by channel group, regional daily totals, and the store KPIs (from `shared/store_kpis`).

# COMMAND ----------

dbutils.widgets.text("catalog", "governance")
dbutils.widgets.text("schema", "code_insights_test")

CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
if not CATALOG or not SCHEMA:
    raise ValueError("Set the 'catalog' and 'schema' widgets")

spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sales lines by channel group

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE sales_by_channel_group AS
# MAGIC SELECT 'digital' AS channel_group, id AS sale_id, store_id, product_id, sale_date, amount, qty
# MAGIC FROM sales
# MAGIC WHERE channel = 'online'
# MAGIC UNION
# MAGIC SELECT 'physical' AS channel_group, id AS sale_id, store_id, product_id, sale_date, amount, qty
# MAGIC FROM sales
# MAGIC WHERE channel = 'in_store'

# COMMAND ----------

# MAGIC %md
# MAGIC ## Regional daily totals

# COMMAND ----------

regional_daily = spark.sql("""
    SELECT region, sale_date, channel_group,
           sum(amount * qty) AS revenue,
           count(*) AS sales
    FROM (
        SELECT DISTINCT g.sale_id, g.channel_group, g.sale_date, g.amount, g.qty, st.region
        FROM sales_by_channel_group g
        JOIN stores st ON g.store_id = st.store_id
    )
    GROUP BY region, sale_date, channel_group
""")
regional_daily.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("regional_daily_sales")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Store KPIs

# COMMAND ----------

# MAGIC %run ./shared/store_kpis

# COMMAND ----------

# Arvix: Interactive display() left in the scheduled job
# Preview of the top stores removed from the job run; uncomment for interactive use.
# display(spark.table("store_kpis").orderBy("last_7d_revenue", ascending=False).limit(20))

