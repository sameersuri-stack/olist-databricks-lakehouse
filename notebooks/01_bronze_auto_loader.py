# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze ingestion with Auto Loader
# MAGIC Incrementally ingests each CSV folder into a Delta table in `olist.bronze`.
# MAGIC
# MAGIC - Auto Loader (`cloudFiles`) remembers which files it already processed (checkpoints), so re-running never duplicates rows.
# MAGIC - Everything lands as **strings** on purpose: bronze keeps the data as it arrived; types are fixed in silver.
# MAGIC - Two lineage columns are added: `_ingested_at` and `_source_file`.
# MAGIC - `order_reviews` needs multi-line CSV options because comments contain line breaks and quotes.

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, col

base = "/Volumes/olist/bronze/raw"
tables = ["orders", "customers", "order_items", "order_payment",
          "order_reviews", "products", "sellers", "geolocation",
          "category_translation"]

for t in tables:
    reader = (spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.schemaLocation", f"{base}/_schemas/{t}"))

    if t == "order_reviews":
        reader = (reader.option("multiLine", "true")
                        .option("quote", '"')
                        .option("escape", '"'))

    (reader.load(f"{base}/{t}/")
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source_file", col("_metadata.file_path"))
      .writeStream
        .option("checkpointLocation", f"{base}/_checkpoints/{t}")
        .trigger(availableNow=True)          # process everything new, then stop
        .toTable(f"olist.bronze.{t}")
        .awaitTermination())
    print("ingested:", t)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Sanity check. Expected: 99441, 99441, 112650, 103886, 99224, 32951, 3095, 1000163, 71
# MAGIC SELECT 'orders' t, COUNT(*) c FROM olist.bronze.orders UNION ALL
# MAGIC SELECT 'customers', COUNT(*) FROM olist.bronze.customers UNION ALL
# MAGIC SELECT 'order_items', COUNT(*) FROM olist.bronze.order_items UNION ALL
# MAGIC SELECT 'order_payment', COUNT(*) FROM olist.bronze.order_payment UNION ALL
# MAGIC SELECT 'order_reviews', COUNT(*) FROM olist.bronze.order_reviews UNION ALL
# MAGIC SELECT 'products', COUNT(*) FROM olist.bronze.products UNION ALL
# MAGIC SELECT 'sellers', COUNT(*) FROM olist.bronze.sellers UNION ALL
# MAGIC SELECT 'geolocation', COUNT(*) FROM olist.bronze.geolocation UNION ALL
# MAGIC SELECT 'category_translation', COUNT(*) FROM olist.bronze.category_translation;

# COMMAND ----------

# MAGIC %md
# MAGIC **Idempotency test:** run the ingestion cell a second time and re-run the count query.
# MAGIC The numbers must not change, because the checkpoints remember the processed files.
