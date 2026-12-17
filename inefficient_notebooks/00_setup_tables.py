# Databricks notebook source
# MAGIC %md
# MAGIC # Setup: source tables
# MAGIC Creates the source tables that `01_orders_pipeline`, `02_store_sales_sql`, `03_store_product_report` and
# MAGIC `04_regional_sales_rollup` read, in `<catalog>.<schema>`.
# MAGIC Run once (or again to rebuild them), before the other notebooks.

# COMMAND ----------

dbutils.widgets.text("catalog", "governance")
dbutils.widgets.text("schema", "code_insights_test")
dbutils.widgets.text("order_rows", "6000000")
dbutils.widgets.text("sales_rows", "30000000")
dbutils.widgets.text("days", "30")

CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
ORDER_ROWS = int(dbutils.widgets.get("order_rows"))
SALES_ROWS = int(dbutils.widgets.get("sales_rows"))
DAYS = int(dbutils.widgets.get("days"))
if not CATALOG or not SCHEMA:
    raise ValueError("Set the 'catalog' and 'schema' widgets")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
T = f"`{CATALOG}`.`{SCHEMA}`"

# COMMAND ----------

from pyspark.sql import functions as F


def pick(values, col):
    return F.element_at(F.array(*[F.lit(v) for v in values]), (col % len(values) + 1).cast("int"))


def save(df, name):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{T}.`{name}`")
    print(f"{CATALOG}.{SCHEMA}.{name}: {spark.table(f'{T}.`{name}`').count()} rows")

# COMMAND ----------

save(
    spark.range(ORDER_ROWS)
    .withColumn("customer_id", (F.col("id") % 300000).cast("int"))
    .withColumn("product_id", (F.col("id") % 5000).cast("int"))
    .withColumn("amount", F.round(F.rand(7) * 1000, 2))
    .withColumn("qty", (F.rand(11) * 20).cast("int") + 1)
    .withColumn("country", pick(["US", "CA", "GB", "DE", "IN"], F.col("id")))
    .withColumn("order_ts", F.timestamp_seconds(F.lit(1767225600) + (F.col("id") * 7919) % (DAYS * 86400)))
    .withColumn("status", pick(["NEW", "PAID", "SHIPPED", "CANCELLED"], F.col("id"))),
    "orders",
)

save(
    spark.range(300000).withColumnRenamed("id", "customer_id")
    .withColumn("segment", pick(["RETAIL", "SMB", "ENTERPRISE"], F.col("customer_id")))
    .withColumn("region", pick(["NORTH", "SOUTH", "EAST", "WEST"], F.col("customer_id"))),
    "customers",
)

save(
    spark.range(5000).withColumnRenamed("id", "product_id")
    .withColumn("list_price", F.round(F.rand(13) * 200 + 1, 2))
    .withColumn("category", F.concat(F.lit("CAT_"), (F.col("product_id") % 40).cast("string")))
    .withColumn("discount_pct", F.when(F.col("product_id") % 10 == 0, 0.15)),
    "products",
)

# COMMAND ----------

save(
    spark.range(SALES_ROWS)
    .withColumn("store_id", (F.col("id") % 200).cast("int"))
    .withColumn("product_id", (F.col("id") % 5000).cast("int"))
    .withColumn("sale_date", F.date_add(F.lit("2026-01-01"), (F.col("id") % 365).cast("int")))
    .withColumn("channel", F.when(F.col("id") % 3 == 0, "online").otherwise("in_store"))
    .withColumn("amount", F.round(F.rand(21) * 250, 2))
    .withColumn("qty", (F.rand(23) * 8).cast("int") + 1)
    .withColumn("customer_ref", F.sha2(F.col("id").cast("string"), 256))
    .withColumn("receipt_text", F.repeat(F.lit("x"), 120))
    .withColumn("device_info", F.sha2((F.col("id") * 31).cast("string"), 256)),
    "sales",
)

save(
    spark.range(200).withColumnRenamed("id", "store_id")
    .withColumn("store_name", F.concat(F.lit("Store "), F.col("store_id").cast("string")))
    .withColumn("region", pick(["NORTH", "SOUTH", "EAST", "WEST"], F.col("store_id")))
    .withColumn("default_discount", F.lit(0.05)),
    "stores",
)

save(
    spark.sql("SELECT explode(sequence(date'2026-01-01', date'2026-12-31')) AS cal_date")
    .withColumn("fiscal_week", F.weekofyear("cal_date"))
    .withColumn("is_holiday", F.dayofweek("cal_date").isin(1, 7)),
    "calendar",
)
