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
# MAGIC -- Arvix: Compute the rolling 7-day CTE once with conditional aggregation instead of five re-scans
# MAGIC -- (the HAVING clause keeps the inner-join semantics: a store needs rows in every slice)
# MAGIC , store_kpi_agg AS (
# MAGIC     SELECT store_id,
# MAGIC            max(revenue)   FILTER (WHERE channel = 'online')   AS best_online_7d_revenue,
# MAGIC            avg(customers) FILTER (WHERE channel = 'online')   AS avg_online_7d_customers,
# MAGIC            max(revenue)   FILTER (WHERE channel = 'in_store') AS best_in_store_7d_revenue,
# MAGIC            avg(customers) FILTER (WHERE channel = 'in_store') AS avg_in_store_7d_customers,
# MAGIC            avg(revenue)   FILTER (WHERE window_end < date'2026-07-01')  AS avg_7d_revenue_h1,
# MAGIC            avg(revenue)   FILTER (WHERE window_end >= date'2026-07-01') AS avg_7d_revenue_h2,
# MAGIC            sum(revenue)   FILTER (WHERE window_end = date'2026-12-31')  AS last_7d_revenue,
# MAGIC            sum(customers) FILTER (WHERE window_end = date'2026-12-31')  AS last_7d_customers
# MAGIC     FROM store_rolling_7d
# MAGIC     GROUP BY store_id
# MAGIC     HAVING count(*) FILTER (WHERE channel = 'online') > 0
# MAGIC        AND count(*) FILTER (WHERE channel = 'in_store') > 0
# MAGIC        AND count(*) FILTER (WHERE window_end < date'2026-07-01') > 0
# MAGIC        AND count(*) FILTER (WHERE window_end >= date'2026-07-01') > 0
# MAGIC        AND count(*) FILTER (WHERE window_end = date'2026-12-31') > 0
# MAGIC )
# MAGIC SELECT st.store_id, st.store_name, st.region,
# MAGIC        k.best_online_7d_revenue, k.avg_online_7d_customers,
# MAGIC        k.best_in_store_7d_revenue, k.avg_in_store_7d_customers,
# MAGIC        k.avg_7d_revenue_h1, k.avg_7d_revenue_h2,
# MAGIC        k.last_7d_revenue, k.last_7d_customers
# MAGIC FROM stores st
# MAGIC JOIN store_kpi_agg k ON st.store_id = k.store_id
