# Olist E-commerce Lakehouse on Databricks

An end-to-end Databricks project on the Brazilian Olist e-commerce dataset: governed medallion tables, a declarative pipeline with data-quality rules, an MLflow-tracked late-delivery model with gated promotion, and a RAG assistant over Portuguese customer reviews, orchestrated as a multi-task Job.

Built on **Databricks Free Edition** (serverless).

## Architecture

```mermaid
flowchart LR
    CSV["Olist CSVs<br/>(Unity Catalog volume)"] -->|Auto Loader| BRONZE["bronze.*"]
    BRONZE -->|batch notebook| SILVER["silver.*"]
    BRONZE -->|"Lakeflow pipeline<br/>+ expectations"| SILVERDP["silver_dp.*"]
    SILVERDP --> GOLD["gold.order_summary"]
    GOLD --> FEAT["gold.late_delivery_features"]
    SILVER --> FEAT
    FEAT --> TRAIN["MLflow training<br/>+ champion gate"]
    TRAIN --> REG["UC model registry<br/>late_delivery_model@champion"]
    SILVERDP --> RAG["review embeddings<br/>+ Llama answers"]
```

## What it demonstrates

| Area | What was built |
|---|---|
| Governance | Unity Catalog: catalog `olist`, schemas `bronze` / `silver` / `silver_dp` / `gold`, a volume for raw files |
| Ingestion | Auto Loader (`cloudFiles`) into bronze, incremental via checkpoints, lineage columns (`_ingested_at`, `_source_file`), multi-line CSV handling for reviews |
| Transformation | Lakeflow declarative pipeline: streaming tables with `expect` / `expect_or_drop` rules, plus a gold materialized view (one row per order) |
| Delta Lake | Transaction log, `MERGE`, time travel, `RESTORE`, liquid clustering, `OPTIMIZE`, `VACUUM ... DRY RUN` |
| ML | Late-delivery classifier, MLflow tracking, Unity Catalog model registry, `@champion` alias, gated promotion |
| GenAI | RAG over ~33k Portuguese reviews: multilingual embeddings, Delta-table vector store, filtered retrieval, grounded Llama answers with citations |
| Orchestration | Job `olist_daily`: pipeline task, then model-training notebook task (daily schedule, paused) |

## Results

- Bronze row counts match the source files; gold `order_summary` has 99,441 rows, one per order (99,441 distinct IDs).
- **Late-delivery model:** ROC-AUC about 0.77, PR-AUC about 0.27 against a random baseline of 0.081 (about 8% of delivered orders are late). Three hyperparameter settings scored within noise of each other (PR-AUC 0.266-0.274), so the limiting factor is the feature set, not tuning.
- **RAG:** 33,080 reviews embedded (384-dim). Off-topic questions return "The reviews do not address this." instead of invented themes.

## Screenshots

**Declarative pipeline graph** (bronze to silver_dp to gold)

![Pipeline graph](docs/screenshots/pipeline_graph.png)

**MLflow run comparison**

![MLflow comparison plot](docs/screenshots/mlflow_compare_plot.png)

![MLflow metrics table](docs/screenshots/mlflow_metrics_table.png)

Columns in the table, left to right: `hgb_deep` (depth 10, lr 0.1, 200 iterations, PR-AUC 0.274), `hgb_shallow` (depth 4, lr 0.05, 300 iterations, PR-AUC 0.266), `hgb_baseline` (depth 6, lr 0.1, 200 iterations, PR-AUC 0.273). Tuning barely moves the score.

## Design decisions worth reading

1. **No target leakage.** Features are limited to what is known at purchase time (price, freight, weight, promised delivery days, states, month, weekday). `delivery_days` and `review_score` exist only after delivery, so they are excluded.
2. **Deterministic split.** `toPandas()` returns rows in a different order on each run, so the same `random_state` produced different test sets and the promotion gate promoted noise. Sorting by `order_id` before splitting fixed it.
3. **Champion/challenger gate.** A new model version becomes `@champion` only if its PR-AUC beats the current champion by more than 0.005.
4. **Imbalance handled explicitly.** `class_weight="balanced"` and PR-AUC. Predictions are risk scores for ranking, not calibrated probabilities.
5. **RAG retrieval fixes.** The question is translated to Portuguese before searching (Portuguese-to-Portuguese matching retrieves better), results pass a similarity cutoff, and fewer than 3 hits means "not addressed". Citations were spot-checked against the retrieved reviews.

## Limitations and next steps

- SCD Type 2 (e.g. on customers) is not implemented.
- Databricks Vector Search is not used; retrieval is numpy cosine similarity over a Delta table, which is fine at this size.
- No reranking step; some generic complaints still slip into topical answers. The cutoff was tuned on three questions, not a labelled evaluation set.
- Every training run registers a new model version, even when it does not win the gate.
- Not packaged with Databricks Asset Bundles / CI yet.

## Repository layout

```
notebooks/
  00_setup_unity_catalog.py        catalog, schemas, volume, optional unzip helper
  01_bronze_auto_loader.py         Auto Loader -> bronze
  02_silver_batch.py               typed, de-duplicated silver tables (batch)
  03_delta_internals.sql           MERGE, time travel, RESTORE, OPTIMIZE, VACUUM
  04_train_late_delivery_model.py  features, MLflow training, registry, champion gate
  05_rag_reviews.py                embeddings, retrieval, grounded answers
pipelines/olist_pipeline/transformations/
  pipeline.py                      declarative pipeline (silver_dp + gold)
data/README.md                     how to get and upload the dataset (data not committed)
docs/screenshots/                  pipeline graph, job run, MLflow runs
```

## How to run it

1. Sign up for **Databricks Free Edition**. Import the notebooks (or add this repo as a Git folder).
2. Run `00_setup_unity_catalog.py`.
3. Download the dataset and upload it to the volume as described in `data/README.md`.
4. Run `01_bronze_auto_loader.py`, then `02_silver_batch.py`.
5. Create an **ETL pipeline** (Jobs & Pipelines -> Create -> ETL pipeline) with source `pipelines/olist_pipeline/transformations/pipeline.py`, default catalog `olist`, default schema `silver_dp`. Run it.
6. Optional: `03_delta_internals.sql`.
7. Run `04_train_late_delivery_model.py`. The first run registers version 1 and sets it as champion.
8. Run `05_rag_reviews.py`.
9. Create a Job `olist_daily` with task 1 = the pipeline (type ETL Pipeline) and task 2 = notebook `04_train_late_delivery_model` (serverless, depends on task 1).

## Data

Olist Brazilian E-Commerce Public Dataset (Kaggle). See `data/README.md` for the source, licence note and expected row counts.

## Author

Tadala Sameer Suri - [GitHub](https://github.com/sameersuri-stack)
