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
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.databricks.adaptive.autoBroadcastJoinThreshold", "-1")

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

store_category_revenue = spark.sql("""
    SELECT g.region, g.store_name, g.category,
           sum(s.amount * s.qty) AS revenue,
           count(*) AS sales
    FROM store_product_grid g
    JOIN sales s
      ON g.store_id = s.store_id
     AND g.product_id = s.product_id
    GROUP BY g.region, g.store_name, g.category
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
    JOIN customers c
      ON trim(cast(o.customer_id AS STRING)) = trim(cast(c.customer_id AS STRING))
    JOIN products p
      ON upper(concat('P-', cast(o.product_id AS STRING))) = upper(concat('P-', cast(p.product_id AS STRING)))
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
# MAGIC   ON date_format(s.sale_date, 'yyyy-MM-dd') = cast(c.cal_date AS STRING)
# MAGIC GROUP BY c.fiscal_week, c.cal_date, c.is_holiday, s.channel
