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

print("orders:", orders.count())
display(orders)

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

print("after cleaning:", clean.count())
display(clean)

# COMMAND ----------

daily = (
    clean.groupBy("order_date", "product_id")
    .agg(
        F.sum("line_total").alias("revenue"),
        F.sum("qty").alias("units"),
        F.countDistinct("customer_id").alias("customers"),
    )
)

print("daily rows:", daily.count())
display(daily.orderBy(F.desc("revenue")))

# COMMAND ----------

best_product_per_day = (
    daily.groupBy("order_date")
    .agg(F.max_by("product_id", "revenue").alias("top_product"), F.max("revenue").alias("top_revenue"))
)

print("days:", best_product_per_day.count())
display(best_product_per_day)

daily.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{T}.daily_product_summary")
best_product_per_day.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{T}.best_product_per_day")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Customer metrics

# COMMAND ----------

w = Window.partitionBy("customer_id").orderBy(F.col("order_ts").desc())

customer_orders = (
    clean.join(customers, "customer_id")
    .withColumn("order_rank", F.row_number().over(w))
    .withColumn("is_recent", F.col("order_rank") <= 5)
    .withColumn("week", F.date_trunc("week", "order_ts"))
)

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


risk_score_udf = F.udf(risk_score, DoubleType())
risk_band_udf = F.udf(risk_band, StringType())

scored = (
    clean.limit(SCORE_ROWS)
    .withColumn("risk_score", risk_score_udf("amount", "qty", "country"))
    .withColumn("risk_band", risk_band_udf("risk_score"))
)
scored.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{T}.scored_orders")

# COMMAND ----------

price_lookup = {}
for row in products.collect():
    price_lookup[row["product_id"]] = (row["list_price"], row["category"])

review_rows = []
for row in scored.filter(F.col("risk_band") == "HIGH").limit(100000).collect():
    list_price, category = price_lookup.get(row["product_id"], (None, None))
    discount = None if not list_price else round(1 - row["amount"] / (list_price * row["qty"]), 4)
    review_rows.append((row["id"], row["product_id"], category, row["amount"], discount))

review = spark.createDataFrame(review_rows, "order_id long, product_id int, category string, amount double, discount double")
review.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{T}.high_risk_review")

# COMMAND ----------

daily_high = []
for d in [r["order_date"] for r in clean.select("order_date").distinct().orderBy("order_date").collect()]:
    n = clean.filter((F.col("order_date") == d) & (F.col("amount") > 800) & (F.col("qty") > 15)).count()
    daily_high.append((d, n))

daily_high_df = spark.createDataFrame(daily_high, "order_date date, high_risk_orders long")
daily_high_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{T}.daily_high_risk")

# COMMAND ----------

pdf = scored.filter(F.col("risk_band") != "LOW").limit(100000).toPandas()

band_totals = {}
for _, r in pdf.iterrows():
    key = (r["country"], r["risk_band"])
    band_totals[key] = band_totals.get(key, 0.0) + r["amount"]

print(len(band_totals), "country/band totals")
