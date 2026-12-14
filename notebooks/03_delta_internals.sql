-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 03 - Delta Lake internals
-- MAGIC Hands-on experiments on `olist.silver.orders` / `olist.silver.order_items`:
-- MAGIC transaction log, MERGE, time travel, RESTORE, liquid clustering, OPTIMIZE, VACUUM.
-- MAGIC Run the cells one at a time and look at the output of each.

-- COMMAND ----------

-- The transaction log as a history (version 0 = table creation)
DESCRIBE HISTORY olist.silver.orders;

-- COMMAND ----------

-- MERGE: relabel 100 orders as 'canceled' (creates version 1)
MERGE INTO olist.silver.orders t
USING (SELECT order_id, 'canceled' AS order_status
       FROM olist.silver.orders LIMIT 100) s
ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET t.order_status = s.order_status;

-- COMMAND ----------

-- Current data (canceled should be about 100 higher)
SELECT order_status, COUNT(*) FROM olist.silver.orders GROUP BY 1 ORDER BY 2 DESC;

-- COMMAND ----------

-- Time travel: the table as it was before the MERGE
SELECT order_status, COUNT(*) FROM olist.silver.orders VERSION AS OF 0 GROUP BY 1 ORDER BY 2 DESC;

-- COMMAND ----------

-- Undo the change (adds a new version that points back to the old files)
RESTORE TABLE olist.silver.orders TO VERSION AS OF 0;

-- COMMAND ----------

-- History now shows: 0 create, 1 MERGE, 2 RESTORE
DESCRIBE HISTORY olist.silver.orders;

-- COMMAND ----------

-- Liquid clustering + compaction
ALTER TABLE olist.silver.order_items CLUSTER BY (order_id);

-- COMMAND ----------

OPTIMIZE olist.silver.order_items;

-- COMMAND ----------

-- numFiles, sizeInBytes, clusteringColumns
DESCRIBE DETAIL olist.silver.order_items;

-- COMMAND ----------

-- Preview only: lists files VACUUM would delete (default retention is 7 days, so usually nothing yet)
VACUUM olist.silver.orders DRY RUN;
