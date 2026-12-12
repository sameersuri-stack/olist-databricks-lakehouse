# Data

The raw data is **not stored in this repo**.

- It is about 120 MB (the geolocation file alone is ~60 MB).
- The dataset is published on Kaggle under a Creative Commons licence (CC BY-NC-SA 4.0 at the time of writing; check the dataset page), so it should be downloaded from the source rather than redistributed.

## Get it

1. Create a free Kaggle account and open **"Brazilian E-Commerce Public Dataset by Olist"** (search for it on Kaggle).
2. Click **Download** and unzip. You should see 9 CSV files.

## Upload to Databricks

Upload each CSV into its own folder inside the Unity Catalog volume `olist.bronze.raw`
(Catalog -> olist -> bronze -> raw -> Create directory -> Upload to this volume).
Each folder must contain exactly one file.

| Folder in the volume | File |
|---|---|
| `orders` | `olist_orders_dataset.csv` |
| `customers` | `olist_customers_dataset.csv` |
| `order_items` | `olist_order_items_dataset.csv` |
| `order_payment` | `olist_order_payments_dataset.csv` |
| `order_reviews` | `olist_order_reviews_dataset.csv` |
| `products` | `olist_products_dataset.csv` |
| `sellers` | `olist_sellers_dataset.csv` |
| `geolocation` | `olist_geolocation_dataset.csv` |
| `category_translation` | `product_category_name_translation.csv` |

Note: the payments folder is named `order_payment` (no "s"); the notebooks use that name.

On a slow connection, zip the CSVs once, upload the zip to the root of the volume, and run the optional unzip cell at the bottom of `notebooks/00_setup_unity_catalog.py`. It creates the folders and places each file for you.

## Expected row counts after bronze ingestion

| Table | Rows |
|---|---|
| orders | 99,441 |
| customers | 99,441 |
| order_items | 112,650 |
| order_payment | 103,886 |
| order_reviews | 99,224 |
| products | 32,951 |
| sellers | 3,095 |
| geolocation | 1,000,163 |
| category_translation | 71 |
