"""Lakeflow declarative pipeline: bronze -> silver_dp (streaming tables) -> gold (materialized view).

Pipeline settings in Databricks:
  - Default catalog: olist
  - Default schema:  silver_dp
  - Source code:     this file
"""
from pyspark import pipelines as dp
from pyspark.sql.functions import (col, to_timestamp, sum as _sum,
                                   countDistinct, avg, datediff)


# ---------------------------------------------------------------- silver (streaming tables)

@dp.table(name="olist.silver_dp.orders")
@dp.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
@dp.expect("has_purchase_ts", "order_purchase_timestamp IS NOT NULL")
def orders():
    return (spark.readStream.table("olist.bronze.orders")
        .select("order_id", "customer_id", "order_status",
                to_timestamp("order_purchase_timestamp").alias("order_purchase_timestamp"),
                to_timestamp("order_delivered_customer_date").alias("order_delivered_customer_date"),
                to_timestamp("order_estimated_delivery_date").alias("order_estimated_delivery_date")))


@dp.table(name="olist.silver_dp.order_items")
@dp.expect_or_drop("valid_keys", "order_id IS NOT NULL AND product_id IS NOT NULL")
@dp.expect_or_drop("positive_price", "price > 0")
def order_items():
    return (spark.readStream.table("olist.bronze.order_items")
        .select("order_id", col("order_item_id").cast("int"), "product_id", "seller_id",
                col("price").cast("double"), col("freight_value").cast("double")))


@dp.table(name="olist.silver_dp.order_reviews")
@dp.expect_or_drop("valid_score", "review_score BETWEEN 1 AND 5")
def order_reviews():
    return (spark.readStream.table("olist.bronze.order_reviews")
        .select("review_id", "order_id",
                col("review_score").cast("int").alias("review_score"),
                "review_comment_message"))


# ---------------------------------------------------------------- gold (materialized view)

@dp.materialized_view(name="olist.gold.order_summary")
def order_summary():
    """One row per order: item totals, review score, delivery time and a late flag."""
    o = spark.read.table("olist.silver_dp.orders")
    i = (spark.read.table("olist.silver_dp.order_items")
         .groupBy("order_id")
         .agg(_sum("price").alias("items_total"),
              _sum("freight_value").alias("freight_total"),
              countDistinct("product_id").alias("num_products")))
    r = (spark.read.table("olist.silver_dp.order_reviews")
         .groupBy("order_id").agg(avg("review_score").alias("review_score")))
    return (o.join(i, "order_id", "left").join(r, "order_id", "left")
        .withColumn("delivery_days",
                    datediff("order_delivered_customer_date", "order_purchase_timestamp"))
        .withColumn("is_late",
                    (col("order_delivered_customer_date") > col("order_estimated_delivery_date")).cast("int")))
