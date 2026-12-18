# Databricks notebook source
# MAGIC %md
# MAGIC # Store product report
# MAGIC Revenue by store and category, order revenue by customer segment, and daily sales on the fiscal calendar.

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
# (removed the settings that forced autoBroadcastJoinThreshold = -1; small dimension tables can now be broadcast)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Store and product grid

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE store_product_grid AS
# MAGIC SELECT st.store_id, st.store_name, st.region, p.product_id, p.category, p.list_price
# MAGIC FROM stores st
# MAGIC JOIN products p ON 1 = 1

# COMMAND ----------

# Arvix: Sales joined to the materialized store x product grid
# store_product_grid is stores CROSS JOIN products, so joining sales to stores and products
# directly gives the same rows without shuffling the 1M-row grid.
store_category_revenue = spark.sql("""
    SELECT st.region, st.store_name, p.category,
           sum(s.amount * s.qty) AS revenue,
           count(*) AS sales
    FROM sales s
    JOIN stores st
      ON st.store_id = s.store_id
    JOIN products p
      ON p.product_id = s.product_id
    GROUP BY st.region, st.store_name, p.category
""")
store_category_revenue.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("store_category_revenue")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Order revenue by segment

# COMMAND ----------

segment_revenue = spark.sql("""
    SELECT c.segment, c.region, p.category,
           sum(o.amount * o.qty) AS revenue,
           count(*) AS orders
    FROM orders o
    -- Arvix: Join keys wrapped in string functions
    JOIN customers c
      ON o.customer_id = c.customer_id
    JOIN products p
      ON o.product_id = p.product_id
    WHERE o.status <> 'CANCELLED'
    GROUP BY c.segment, c.region, p.category
""")
segment_revenue.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("segment_category_revenue")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Daily sales on the fiscal calendar

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE fiscal_daily_sales AS
# MAGIC SELECT c.fiscal_week, c.cal_date, c.is_holiday, s.channel,
# MAGIC        sum(s.amount * s.qty) AS revenue,
# MAGIC        count(*) AS sales
# MAGIC FROM sales s
# MAGIC JOIN calendar c
# MAGIC -- Arvix: Date join done on formatted strings
# MAGIC   ON s.sale_date = c.cal_date
# MAGIC GROUP BY c.fiscal_week, c.cal_date, c.is_holiday, s.channel
