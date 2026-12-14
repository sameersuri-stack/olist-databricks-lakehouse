# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Late-delivery model (features -> train -> register -> gated promotion)
# MAGIC Self-contained so a Databricks Job can run it unattended.
# MAGIC
# MAGIC **Design notes**
# MAGIC - Only features known at purchase time are used (no leakage). `delivery_days` and `review_score` are excluded because they only exist after delivery.
# MAGIC - The train/test split is deterministic: rows are sorted by `order_id` before splitting. Without this, `toPandas()` returns rows in a different order each run, so two runs are scored on different test sets and the promotion gate ends up promoting noise.
# MAGIC - Class imbalance (~8% late) is handled with `class_weight="balanced"` and judged by ROC-AUC / PR-AUC, not accuracy.
# MAGIC - A new version only becomes `@champion` if its PR-AUC beats the current champion by more than 0.005.
# MAGIC
# MAGIC Prerequisites: notebooks 00-02 and the declarative pipeline (creates `olist.gold.order_summary`) have been run.

# COMMAND ----------

import mlflow, numpy as np
from mlflow import MlflowClient
from mlflow.models import infer_signature
from pyspark.sql.functions import col, month, dayofweek, datediff, first, sum as _sum
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.compose import ColumnTransformer
from sklearn.preprocessing import OrdinalEncoder
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import roc_auc_score, average_precision_score

mlflow.set_registry_uri("databricks-uc")
MODEL = "olist.gold.late_delivery_model"

# COMMAND ----------

# 1. Build the feature table from gold/silver
cust = spark.table("olist.silver.customers").select("customer_id", "customer_state")
items = (spark.table("olist.silver_dp.order_items")
    .join(spark.table("olist.silver.products").select("product_id", "product_weight_g"), "product_id", "left")
    .join(spark.table("olist.silver.sellers").select("seller_id", "seller_state"), "seller_id", "left")
    .groupBy("order_id")
    .agg(_sum("product_weight_g").alias("total_weight_g"), first("seller_state").alias("seller_state")))

features = (spark.table("olist.gold.order_summary")
    .filter((col("order_status") == "delivered") & col("is_late").isNotNull())
    .join(cust, "customer_id", "left").join(items, "order_id", "left")
    .select("order_id", "items_total", "freight_total", "num_products", "total_weight_g",
            month("order_purchase_timestamp").alias("purchase_month"),
            dayofweek("order_purchase_timestamp").alias("purchase_dow"),
            datediff("order_estimated_delivery_date", "order_purchase_timestamp").alias("promised_days"),
            "customer_state", "seller_state", col("is_late").alias("label")))
features.write.mode("overwrite").saveAsTable("olist.gold.late_delivery_features")
print("feature rows:", features.count())   # expect 96470

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Class balance: expect roughly 88,644 on time vs 7,826 late (~8.1%)
# MAGIC SELECT label, COUNT(*) FROM olist.gold.late_delivery_features GROUP BY 1;

# COMMAND ----------

# 2. Train (deterministic split)
df = (spark.table("olist.gold.late_delivery_features").toPandas()
        .sort_values("order_id").reset_index(drop=True))
cat_cols = ["customer_state", "seller_state"]
num_cols = [c for c in df.columns if c not in cat_cols + ["order_id", "label"]]
df[num_cols] = df[num_cols].astype(float)
X, y = df[cat_cols + num_cols], df["label"].astype(int)
X_train, X_test, y_train, y_test = train_test_split(
    X, y, test_size=0.2, stratify=y, random_state=42)

pre = ColumnTransformer(
    [("cat", OrdinalEncoder(handle_unknown="use_encoded_value", unknown_value=np.nan), cat_cols)],
    remainder="passthrough")
pipe = Pipeline([("pre", pre),
                 ("clf", HistGradientBoostingClassifier(
                     categorical_features=[0, 1], random_state=42,
                     max_iter=200, learning_rate=0.1, max_depth=6, class_weight="balanced"))])

with mlflow.start_run(run_name="scheduled_train"):
    pipe.fit(X_train, y_train)
    proba = pipe.predict_proba(X_test)[:, 1]
    roc, pr = roc_auc_score(y_test, proba), average_precision_score(y_test, proba)
    mlflow.log_metric("roc_auc", roc)
    mlflow.log_metric("pr_auc", pr)
    sig = infer_signature(X_train.head(100), pipe.predict_proba(X_train.head(100))[:, 1])
    mlflow.sklearn.log_model(pipe, "model", signature=sig, registered_model_name=MODEL)

print(f"ROC-AUC {roc:.3f} | PR-AUC {pr:.3f} | random baseline {y_test.mean():.3f}")

# COMMAND ----------

# 3. Gated promotion: champion/challenger
client = MlflowClient()
new_v = max(int(v.version) for v in client.search_model_versions(f"name='{MODEL}'"))

try:
    champ = client.get_model_version_by_alias(MODEL, "champion")
    champ_pr = client.get_run(champ.run_id).data.metrics["pr_auc"]
except Exception:
    champ_pr = None    # first ever run: no champion yet

if champ_pr is None:
    client.set_registered_model_alias(MODEL, "champion", new_v)
    print(f"v{new_v} set as first champion: PR-AUC {pr:.3f}")
elif pr > champ_pr + 0.005:
    client.set_registered_model_alias(MODEL, "champion", new_v)
    print(f"v{new_v} promoted: PR-AUC {pr:.3f} vs {champ_pr:.3f}")
else:
    print(f"v{new_v} kept as challenger: PR-AUC {pr:.3f} vs champion {champ_pr:.3f}")

# COMMAND ----------

# 4. Score a few orders with the champion, loaded by alias (how production code would)
m = mlflow.sklearn.load_model(f"models:/{MODEL}@champion")
print(m.predict_proba(X_test.head(5))[:, 1])   # risk SCORES (class-weighted), use for ranking, not as calibrated probabilities
