# Databricks notebook source
# MAGIC %md
# MAGIC # Store KPIs
# MAGIC Run from `04_regional_sales_rollup` (`%run ./shared/store_kpis`), after it sets the catalog and schema.
# MAGIC Writes `store_kpis`: rolling 7-day revenue and customers per store, by channel and half year, and the
# MAGIC last 7 days of the year.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE store_kpis AS
# MAGIC WITH store_rolling_7d AS (
# MAGIC     SELECT store_id, channel, window_end,
# MAGIC            sum(amount * qty) AS revenue,
# MAGIC            count(*) AS sales,
# MAGIC            count(DISTINCT customer_ref) AS customers
# MAGIC     FROM sales
# MAGIC     LATERAL VIEW explode(sequence(sale_date, date_add(sale_date, 6))) w AS window_end
# MAGIC     GROUP BY store_id, channel, window_end
# MAGIC )
# MAGIC SELECT st.store_id, st.store_name, st.region,
# MAGIC        o.best_online_7d_revenue, o.avg_online_7d_customers,
# MAGIC        i.best_in_store_7d_revenue, i.avg_in_store_7d_customers,
# MAGIC        h1.avg_7d_revenue_h1, h2.avg_7d_revenue_h2,
# MAGIC        l.last_7d_revenue, l.last_7d_customers
# MAGIC FROM stores st
# MAGIC JOIN (
# MAGIC     SELECT store_id, max(revenue) AS best_online_7d_revenue, avg(customers) AS avg_online_7d_customers
# MAGIC     FROM store_rolling_7d
# MAGIC     WHERE channel = 'online'
# MAGIC     GROUP BY store_id
# MAGIC ) o ON st.store_id = o.store_id
# MAGIC JOIN (
# MAGIC     SELECT store_id, max(revenue) AS best_in_store_7d_revenue, avg(customers) AS avg_in_store_7d_customers
# MAGIC     FROM store_rolling_7d
# MAGIC     WHERE channel = 'in_store'
# MAGIC     GROUP BY store_id
# MAGIC ) i ON st.store_id = i.store_id
# MAGIC JOIN (
# MAGIC     SELECT store_id, avg(revenue) AS avg_7d_revenue_h1
# MAGIC     FROM store_rolling_7d
# MAGIC     WHERE window_end < date'2026-07-01'
# MAGIC     GROUP BY store_id
# MAGIC ) h1 ON st.store_id = h1.store_id
# MAGIC JOIN (
# MAGIC     SELECT store_id, avg(revenue) AS avg_7d_revenue_h2
# MAGIC     FROM store_rolling_7d
# MAGIC     WHERE window_end >= date'2026-07-01'
# MAGIC     GROUP BY store_id
# MAGIC ) h2 ON st.store_id = h2.store_id
# MAGIC JOIN (
# MAGIC     SELECT store_id, sum(revenue) AS last_7d_revenue, sum(customers) AS last_7d_customers
# MAGIC     FROM store_rolling_7d
# MAGIC     WHERE window_end = date'2026-12-31'
# MAGIC     GROUP BY store_id
# MAGIC ) l ON st.store_id = l.store_id
