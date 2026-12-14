# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - RAG assistant over Portuguese customer reviews
# MAGIC Ask questions in English ("Why are customers unhappy with furniture?") and get answers grounded in the reviews.
# MAGIC
# MAGIC **Pipeline**
# MAGIC 1. Corpus: reviews with comment text (~33k) joined to the product category.
# MAGIC 2. Embeddings: `paraphrase-multilingual-MiniLM-L12-v2` (local, multilingual, 384-dim). The hosted Databricks embedding models are English-only and the reviews are Portuguese.
# MAGIC 3. Vector store: a Delta table (`olist.gold.review_embeddings`); search is cosine similarity with numpy (fast enough at 33k vectors).
# MAGIC 4. Query: the English question is translated to Portuguese first (Portuguese-to-Portuguese matching retrieves much better), then filtered by category / star rating.
# MAGIC 5. Answer: `ai_query` with a Databricks-hosted Llama model, told to use ONLY the retrieved reviews and to cite review numbers.
# MAGIC 6. Guardrails: a similarity cutoff plus a minimum number of hits. If too few reviews are relevant, the answer is "The reviews do not address this."
# MAGIC
# MAGIC Prerequisite: notebooks 00-02 and the declarative pipeline have been run.

# COMMAND ----------

# MAGIC %pip install sentence-transformers -q

# COMMAND ----------

# MAGIC %restart_python

# COMMAND ----------

# 1. Corpus
reviews = spark.sql("""
  SELECT r.review_id, r.order_id, r.review_score, r.review_comment_message AS text,
         p.category
  FROM olist.silver_dp.order_reviews r
  JOIN olist.silver_dp.order_items i ON r.order_id = i.order_id
  JOIN olist.silver.products p ON i.product_id = p.product_id
  WHERE r.review_comment_message IS NOT NULL
    AND length(r.review_comment_message) > 20
""").dropDuplicates(["review_id"]).toPandas()
print(len(reviews))   # about 33,080

# COMMAND ----------

# 2. Embed (about 10 minutes on serverless CPU; add .limit(12000) in the query above for a quicker demo)
from sentence_transformers import SentenceTransformer
import numpy as np

emb = SentenceTransformer("paraphrase-multilingual-MiniLM-L12-v2")
emb.max_seq_length = 96
vectors = emb.encode(reviews["text"].tolist(), batch_size=64,
                     normalize_embeddings=True, show_progress_bar=True)
print(vectors.shape)   # (33080, 384)

# COMMAND ----------

# 3. Save the vector store as a Delta table
out = reviews.copy()
out["review_score"] = out["review_score"].astype(int)
out["embedding"] = [v.tolist() for v in vectors]
spark.createDataFrame(out).write.mode("overwrite").saveAsTable("olist.gold.review_embeddings")
print("saved")

# COMMAND ----------

# OPTIONAL - in a NEW session, reload the saved embeddings instead of re-embedding (skip cells 1-3)
# import numpy as np
# from sentence_transformers import SentenceTransformer
# emb = SentenceTransformer("paraphrase-multilingual-MiniLM-L12-v2"); emb.max_seq_length = 96
# saved = spark.table("olist.gold.review_embeddings").toPandas()
# vectors = np.array(saved["embedding"].tolist(), dtype="float32")
# reviews = saved.drop(columns=["embedding"])

# COMMAND ----------

# 4. Retrieval + generation
LLM = "databricks-meta-llama-3-3-70b-instruct"

def llm(prompt):
    spark.createDataFrame([(prompt,)], ["p"]).createOrReplaceTempView("llm_prompt")
    return spark.sql(f"SELECT ai_query('{LLM}', p) a FROM llm_prompt").first()["a"]

def to_pt(q):
    return llm("Translate to Brazilian Portuguese, phrased like a customer review. "
               f"Output only the translation: {q}").strip()

def retrieve(q_pt, k=10, category=None, max_score=None, min_sim=0.68):
    qv = emb.encode([q_pt], normalize_embeddings=True)[0]
    scores = vectors @ qv
    hits = []
    for i in np.argsort(-scores):
        if scores[i] < min_sim: break
        if category and reviews.category.iloc[i] != category: continue
        if max_score and reviews.review_score.iloc[i] > max_score: continue
        hits.append((int(reviews.review_score.iloc[i]), reviews.category.iloc[i], reviews.text.iloc[i]))
        if len(hits) == k: break
    return hits

def ask(question, k=10, category=None, max_score=None, min_sim=0.68):
    hits = retrieve(to_pt(question), k, category, max_score, min_sim)
    if len(hits) < 3:
        return "The reviews do not address this."
    context = "\n".join(f"[{n+1}] ({c}, {s} stars) {t}" for n, (s, c, t) in enumerate(hits))
    prompt = ("You analyze Brazilian e-commerce customer reviews (in Portuguese). "
              "Answer in English using ONLY the reviews below. "
              "Group the answer into at most 4 themes. For each theme give the review "
              "numbers that support it and one short Portuguese quote. "
              "Do NOT infer anything the reviews don't say; if they don't answer the "
              "question, reply exactly: 'The reviews do not address this.'\n\n"
              f"Reviews:\n{context}\n\nQuestion: {question}")
    return llm(prompt)

# COMMAND ----------

# 5. Demo. Expect themed answers for the first, "The reviews do not address this." for the other two.
print(ask("Do customers complain about sellers not responding?", max_score=2))
print(ask("Do customers like mountain bikes with suspension?"))
print(ask("Who won the World Cup?"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Calibrating the cutoff
# MAGIC Top-5 cosine similarities observed: on-topic query 0.71-0.75; off-topic queries 0.52-0.67 (one outlier each).
# MAGIC So `min_sim=0.68` plus "at least 3 hits" separates them. This was tuned on three questions; a proper evaluation would use a labelled set of questions with known relevant reviews.

# COMMAND ----------

def top_scores(q, n=5):
    qv = emb.encode([q], normalize_embeddings=True)[0]
    return [round(float(x), 2) for x in np.sort(vectors @ qv)[::-1][:n]]

print(top_scores("vendedor não responde, sem resposta do vendedor"))
print(top_scores("bicicleta de montanha com suspensão"))
print(top_scores("quem ganhou a copa do mundo"))
