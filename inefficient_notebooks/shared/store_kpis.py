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
# MAGIC -- Arvix: Rolling-window CTE recomputed five times
# MAGIC -- One pass over store_rolling_7d with conditional aggregates; the HAVING keeps the inner-join
# MAGIC -- semantics of the former five subqueries (a store needs rows in every slice).
# MAGIC , store_kpi_agg AS (
# MAGIC     SELECT store_id,
# MAGIC            max(CASE WHEN channel = 'online' THEN revenue END) AS best_online_7d_revenue,
# MAGIC            avg(CASE WHEN channel = 'online' THEN customers END) AS avg_online_7d_customers,
# MAGIC            max(CASE WHEN channel = 'in_store' THEN revenue END) AS best_in_store_7d_revenue,
# MAGIC            avg(CASE WHEN channel = 'in_store' THEN customers END) AS avg_in_store_7d_customers,
# MAGIC            avg(CASE WHEN window_end < date'2026-07-01' THEN revenue END) AS avg_7d_revenue_h1,
# MAGIC            avg(CASE WHEN window_end >= date'2026-07-01' THEN revenue END) AS avg_7d_revenue_h2,
# MAGIC            sum(CASE WHEN window_end = date'2026-12-31' THEN revenue END) AS last_7d_revenue,
# MAGIC            sum(CASE WHEN window_end = date'2026-12-31' THEN customers END) AS last_7d_customers
# MAGIC     FROM store_rolling_7d
# MAGIC     GROUP BY store_id
# MAGIC     HAVING count_if(channel = 'online') > 0
# MAGIC        AND count_if(channel = 'in_store') > 0
# MAGIC        AND count_if(window_end < date'2026-07-01') > 0
# MAGIC        AND count_if(window_end >= date'2026-07-01') > 0
# MAGIC        AND count_if(window_end = date'2026-12-31') > 0
# MAGIC )
# MAGIC SELECT st.store_id, st.store_name, st.region,
# MAGIC        k.best_online_7d_revenue, k.avg_online_7d_customers,
# MAGIC        k.best_in_store_7d_revenue, k.avg_in_store_7d_customers,
# MAGIC        k.avg_7d_revenue_h1, k.avg_7d_revenue_h2,
# MAGIC        k.last_7d_revenue, k.last_7d_customers
# MAGIC FROM stores st
# MAGIC JOIN store_kpi_agg k ON st.store_id = k.store_id
