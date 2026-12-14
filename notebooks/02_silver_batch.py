# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver layer (batch version)
# MAGIC Casts types, de-duplicates and drops bad rows. Writes to `olist.silver`.
# MAGIC
# MAGIC This is the hand-written, full-refresh version. The same logic is re-implemented as a
# MAGIC declarative pipeline with data-quality rules in `pipelines/olist_pipeline/` (writes to `olist.silver_dp`).
# MAGIC The model-training notebook still reads `silver.customers`, `silver.products` and `silver.sellers` from here.

# COMMAND ----------

from pyspark.sql.functions import col, to_timestamp, coalesce

b = "olist.bronze"

def save(df, name):
    df.write.mode("overwrite").saveAsTable(f"olist.silver.{name}")
    print(name, df.count())

# orders: timestamps
ts_cols = ["order_purchase_timestamp", "order_approved_at",
           "order_delivered_carrier_date", "order_delivered_customer_date",
           "order_estimated_delivery_date"]
orders = (spark.table(f"{b}.orders").dropDuplicates(["order_id"])
    .select("order_id", "customer_id", "order_status",
            *[to_timestamp(c).alias(c) for c in ts_cols]))
save(orders, "orders")

# customers
customers = (spark.table(f"{b}.customers").dropDuplicates(["customer_id"])
    .select("customer_id", "customer_unique_id", "customer_zip_code_prefix",
            "customer_city", "customer_state"))
save(customers, "customers")

# order items: numbers + timestamp
items = (spark.table(f"{b}.order_items")
    .select("order_id",
            col("order_item_id").cast("int"),
            "product_id", "seller_id",
            to_timestamp("shipping_limit_date").alias("shipping_limit_date"),
            col("price").cast("double"),
            col("freight_value").cast("double")))
save(items, "order_items")

# payments
payments = (spark.table(f"{b}.order_payment")
    .select("order_id",
            col("payment_sequential").cast("int"),
            "payment_type",
            col("payment_installments").cast("int"),
            col("payment_value").cast("double")))
save(payments, "order_payments")

# reviews: drop rows broken by bad parsing (score must be 1-5)
reviews = (spark.table(f"{b}.order_reviews")
    .select("review_id", "order_id",
            col("review_score").cast("int").alias("review_score"),
            "review_comment_title", "review_comment_message",
            to_timestamp("review_creation_date").alias("review_creation_date"),
            to_timestamp("review_answer_timestamp").alias("review_answer_timestamp"))
    .filter(col("review_score").between(1, 5) & col("order_id").isNotNull())
    .dropDuplicates(["review_id", "order_id"]))
save(reviews, "order_reviews")

# products: fix the "lenght" typo in the source, cast, add English category
tr = spark.table(f"{b}.category_translation")
products = (spark.table(f"{b}.products").dropDuplicates(["product_id"])
    .join(tr, "product_category_name", "left")
    .select("product_id",
            coalesce("product_category_name_english", "product_category_name").alias("category"),
            col("product_name_lenght").cast("int").alias("name_length"),
            col("product_description_lenght").cast("int").alias("description_length"),
            col("product_photos_qty").cast("int"),
            col("product_weight_g").cast("double"),
            col("product_length_cm").cast("double"),
            col("product_height_cm").cast("double"),
            col("product_width_cm").cast("double")))
save(products, "products")

# sellers
save(spark.table(f"{b}.sellers").dropDuplicates(["seller_id"]), "sellers")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Types should now be timestamp / int / double instead of string
# MAGIC DESCRIBE TABLE olist.silver.orders;
