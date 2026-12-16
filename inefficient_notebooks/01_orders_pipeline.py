# Databricks notebook source
# MAGIC %md
# MAGIC # Orders pipeline
# MAGIC Daily product summary, customer metrics and order risk review.

# COMMAND ----------

dbutils.widgets.text("catalog", "governance")
dbutils.widgets.text("schema", "code_insights_test")
dbutils.widgets.text("score_rows", "1000000")

CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
SCORE_ROWS = int(dbutils.widgets.get("score_rows"))
if not CATALOG or not SCHEMA:
    raise ValueError("Set the 'catalog' and 'schema' widgets")
T = f"`{CATALOG}`.`{SCHEMA}`"

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType
from pyspark.sql.window import Window

orders = spark.table(f"{T}.orders")
customers = spark.table(f"{T}.customers")
products = spark.table(f"{T}.products")

# Arvix: Remove exploratory count() and display() calls
# (debug: print("orders:", orders.count()); display(orders))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Daily product summary

# COMMAND ----------

clean = (
    orders
    .filter(F.col("status") != "CANCELLED")
    .filter(F.col("amount") > 5)
    .withColumn("order_date", F.to_date("order_ts"))
    .withColumn("line_total", F.col("amount") * F.col("qty"))
)

# Arvix: Remove exploratory count() and display() calls
# (debug: print("after cleaning:", clean.count()); display(clean))

# COMMAND ----------

daily = (
    clean.groupBy("order_date", "product_id")
    .agg(
        F.sum("line_total").alias("revenue"),
        F.sum("qty").alias("units"),
        F.countDistinct("customer_id").alias("customers"),
    )
)

# Arvix: Remove exploratory count() and display() calls
# (debug: print("daily rows:", daily.count()); display(daily.orderBy(F.desc("revenue"))))

# COMMAND ----------

# Arvix: Remove exploratory count() and display() calls
# Arvix: Derive best_product_per_day from the written daily summary instead of recomputing it
daily.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{T}.daily_product_summary")

best_product_per_day = (
    spark.table(f"{T}.daily_product_summary").groupBy("order_date")
    .agg(F.max_by("product_id", "revenue").alias("top_product"), F.max("revenue").alias("top_revenue"))
)

best_product_per_day.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{T}.best_product_per_day")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Customer metrics

# COMMAND ----------

w = Window.partitionBy("customer_id").orderBy(F.col("order_ts").desc())

# Arvix: Cache customer_orders reused by four writes
customer_orders = (
    clean.join(customers, "customer_id")
    .withColumn("order_rank", F.row_number().over(w))
    .withColumn("is_recent", F.col("order_rank") <= 5)
    .withColumn("week", F.date_trunc("week", "order_ts"))
).cache()

# COMMAND ----------

by_segment = (
    customer_orders.groupBy("segment", "week")
    .agg(F.sum("line_total").alias("spend"), F.countDistinct("customer_id").alias("customers"))
)
by_segment.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{T}.customer_spend_by_segment")

# COMMAND ----------

by_region = (
    customer_orders.filter("is_recent")
    .groupBy("region")
    .agg(F.avg("line_total").alias("avg_recent_order"), F.count("*").alias("recent_orders"))
)
by_region.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{T}.customer_recent_by_region")

# COMMAND ----------

top_customers = (
    customer_orders.groupBy("customer_id", "segment")
    .agg(F.sum("line_total").alias("lifetime_spend"), F.max("order_rank").alias("orders"))
    .orderBy(F.desc("lifetime_spend"))
    .limit(1000)
)
top_customers.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{T}.top_customers")

# COMMAND ----------

weekly_trend = (
    customer_orders.groupBy("week", "region", "segment")
    .agg(F.sum("line_total").alias("spend"), F.sum(F.col("is_recent").cast("int")).alias("recent_orders"))
)
weekly_trend.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{T}.customer_weekly_trend")
# Arvix: Cache customer_orders reused by four writes
customer_orders.unpersist()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Order risk review

# COMMAND ----------

def risk_score(amount, qty, country):
    score = 0.0
    if amount is not None and amount > 800:
        score += 0.5
    elif amount is not None and amount > 400:
        score += 0.2
    if qty is not None and qty > 15:
        score += 0.3
    if country in ("IN", "DE"):
        score += 0.1
    return round(score, 2)


def risk_band(score):
    if score >= 0.7:
        return "HIGH"
    if score >= 0.3:
        return "MEDIUM"
    return "LOW"


# Arvix: Replace Python UDFs with built-in column expressions
# (same logic as risk_score / risk_band above, evaluated natively in the JVM)
risk_score_col = F.round(
    F.when(F.col("amount") > 800, F.lit(0.5)).when(F.col("amount") > 400, F.lit(0.2)).otherwise(F.lit(0.0))
    + F.when(F.col("qty") > 15, F.lit(0.3)).otherwise(F.lit(0.0))
    + F.when(F.col("country").isin("IN", "DE"), F.lit(0.1)).otherwise(F.lit(0.0)),
    2,
).cast(DoubleType())
risk_band_col = (
    F.when(F.col("risk_score") >= 0.7, F.lit("HIGH"))
    .when(F.col("risk_score") >= 0.3, F.lit("MEDIUM"))
    .otherwise(F.lit("LOW"))
)

scored = (
    clean.limit(SCORE_ROWS)
    .withColumn("risk_score", risk_score_col)
    .withColumn("risk_band", risk_band_col)
)
scored.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{T}.scored_orders")
# Arvix: Reuse the written scored_orders table instead of recomputing scored
scored = spark.table(f"{T}.scored_orders")

# COMMAND ----------

# Arvix: Replace driver-side collect loops with a broadcast join
# (product lookup: one row per product_id, as the former dict lookup kept one entry per key)
price_lookup = products.select("product_id", "list_price", "category").dropDuplicates(["product_id"])

review = (
    scored.filter(F.col("risk_band") == "HIGH").limit(100000)
    .select("id", "product_id", "amount", "qty")
    .join(F.broadcast(price_lookup), "product_id", "left")
    .select(
        F.col("id").cast("long").alias("order_id"),
        F.col("product_id").cast("int").alias("product_id"),
        F.col("category").cast("string").alias("category"),
        F.col("amount").cast("double").alias("amount"),
        F.when(
            F.col("list_price").isNull() | (F.col("list_price") == 0), F.lit(None).cast("double")
        ).otherwise(
            F.round(1 - F.col("amount") / (F.col("list_price") * F.col("qty")), 4)
        ).cast("double").alias("discount"),
    )
)
review.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{T}.high_risk_review")

# COMMAND ----------

# Arvix: Replace per-date count() loop with one aggregation
# (null order_date keeps a 0 count, as the former equality filter never matched it)
daily_high_df = (
    clean.groupBy("order_date")
    .agg(
        F.sum(
            F.when(
                F.col("order_date").isNotNull() & (F.col("amount") > 800) & (F.col("qty") > 15), F.lit(1)
            ).otherwise(F.lit(0))
        ).cast("long").alias("high_risk_orders")
    )
    .select(F.col("order_date").cast("date").alias("order_date"), "high_risk_orders")
)
daily_high_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{T}.daily_high_risk")

# COMMAND ----------

# Arvix: Aggregate in Spark instead of toPandas() + iterrows()
band_totals = {
    (r["country"], r["risk_band"]): r["amount"]
    for r in (
        scored.filter(F.col("risk_band") != "LOW").limit(100000)
        .groupBy("country", "risk_band")
        .agg(F.sum("amount").alias("amount"))
        .collect()
    )
}

print(len(band_totals), "country/band totals")
