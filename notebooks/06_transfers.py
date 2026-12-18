# Databricks notebook source
# MAGIC %md
# MAGIC # 06 - Virements : Bronze, Silver, Gold
# MAGIC Lit contreparties.csv. Ecrit bronze_contreparties, silver_virements, silver_virements_rejects, gold_transfer_edges.
# MAGIC Les auto-virements (meme client des deux cotes) sont mis en quarantaine avec le motif auto_virement.

# COMMAND ----------

from pyspark.sql import functions as F

df = (spark.read.csv("/Volumes/workspace/default/raw/contreparties.csv", header=True)
      .withColumn("source_file", F.col("_metadata.file_path"))
      .withColumn("loaded_at", F.current_timestamp()))
df.write.format("delta").mode("overwrite").saveAsTable("workspace.default.bronze_contreparties")
print(spark.table("workspace.default.bronze_contreparties").count())   # attendu : 79887

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.default.silver_virements AS
# MAGIC WITH v AS (
# MAGIC   SELECT t.tx_id, t.date, t.montant_mad,
# MAGIC          a.client_id AS client_from, b.client_id AS client_to
# MAGIC   FROM workspace.default.silver_transactions t
# MAGIC   JOIN (SELECT DISTINCT tx_id, compte_contrepartie
# MAGIC         FROM workspace.default.bronze_contreparties) c USING (tx_id)
# MAGIC   JOIN workspace.default.silver_comptes a ON a.compte_id = t.compte_id
# MAGIC   JOIN workspace.default.silver_comptes b ON b.compte_id = c.compte_contrepartie
# MAGIC   WHERE t.categorie = 'virement' AND t.sens = 'debit'
# MAGIC )
# MAGIC SELECT * FROM v WHERE client_from <> client_to;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.default.silver_virements_rejects AS
# MAGIC SELECT t.tx_id, t.date, t.montant_mad,
# MAGIC        a.client_id AS client_from, b.client_id AS client_to,
# MAGIC        'auto_virement' AS motif
# MAGIC FROM workspace.default.silver_transactions t
# MAGIC JOIN (SELECT DISTINCT tx_id, compte_contrepartie
# MAGIC       FROM workspace.default.bronze_contreparties) c USING (tx_id)
# MAGIC JOIN workspace.default.silver_comptes a ON a.compte_id = t.compte_id
# MAGIC JOIN workspace.default.silver_comptes b ON b.compte_id = c.compte_contrepartie
# MAGIC WHERE t.categorie = 'virement' AND t.sens = 'debit'
# MAGIC   AND a.client_id = b.client_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.default.gold_transfer_edges AS
# MAGIC SELECT client_from, client_to,
# MAGIC        COUNT(*)                  AS nb_virements,
# MAGIC        ROUND(SUM(montant_mad), 2) AS total_mad
# MAGIC FROM workspace.default.silver_virements
# MAGIC GROUP BY client_from, client_to;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   (SELECT COUNT(*) FROM workspace.default.silver_virements)         AS virements_valides,
# MAGIC   (SELECT COUNT(*) FROM workspace.default.silver_virements_rejects) AS auto_virements,
# MAGIC   (SELECT COUNT(*) FROM workspace.default.bronze_contreparties c
# MAGIC      JOIN workspace.default.silver_transactions t USING (tx_id))    AS attendu,
# MAGIC   (SELECT COUNT(*) FROM workspace.default.gold_transfer_edges)      AS aretes,
# MAGIC   (SELECT SUM(nb_virements) FROM workspace.default.gold_transfer_edges) AS somme_nb_virements;
