# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Unity Catalog setup
# MAGIC Creates the `olist` catalog, the medallion schemas, and the volume that holds the raw CSVs.
# MAGIC Run this first. Then upload the CSVs (see `data/README.md`).

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS olist;
# MAGIC CREATE SCHEMA IF NOT EXISTS olist.bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS olist.silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS olist.silver_dp;   -- written by the declarative pipeline
# MAGIC CREATE SCHEMA IF NOT EXISTS olist.gold;
# MAGIC CREATE VOLUME IF NOT EXISTS olist.bronze.raw;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW SCHEMAS IN olist;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Optional: unzip helper (slow connections)
# MAGIC Zip the 9 CSVs into `olist.zip`, upload it to the root of the volume, then run this cell.
# MAGIC It creates one folder per table and puts each file in the right place.

# COMMAND ----------

import zipfile, os, shutil

base = "/Volumes/olist/bronze/raw"
zip_path = f"{base}/olist.zip"   # change if your zip has another name

mapping = {
    "olist_orders_dataset.csv": "orders",
    "olist_customers_dataset.csv": "customers",
    "olist_order_items_dataset.csv": "order_items",
    "olist_order_payments_dataset.csv": "order_payment",
    "olist_order_reviews_dataset.csv": "order_reviews",
    "olist_products_dataset.csv": "products",
    "olist_sellers_dataset.csv": "sellers",
    "olist_geolocation_dataset.csv": "geolocation",
    "product_category_name_translation.csv": "category_translation",
}

with zipfile.ZipFile(zip_path) as z:
    for name, folder in mapping.items():
        os.makedirs(f"{base}/{folder}", exist_ok=True)
        with z.open(name) as src, open(f"{base}/{folder}/{name}", "wb") as dst:
            shutil.copyfileobj(src, dst)
        print("done:", folder)

# COMMAND ----------

# Verify: 9 folders with 1 file each (sizes in MB)
for f in dbutils.fs.ls(base):
    if f.isDir():
        files = dbutils.fs.ls(f.path)
        print(f"{f.name:<25} {len(files)} file(s)", [(x.name, round(x.size / 1e6, 1)) for x in files])
