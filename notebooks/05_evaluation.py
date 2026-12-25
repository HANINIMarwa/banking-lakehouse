# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Evaluation of the risk score
# MAGIC Compares gold_risk_v1 and gold_risk_v2 against the hidden ground truth (405 clients whose activity declines).
# MAGIC The ground truth is only used here and as the label of the models in 08_churn_model. The scores never read it.

# COMMAND ----------

import pandas as pd

truth = spark.createDataFrame(
    pd.read_csv("/Volumes/workspace/default/raw/_hidden_droppers.csv")
)
truth.write.mode("overwrite").saveAsTable("workspace.default.hidden_droppers_truth")
print(spark.table("workspace.default.hidden_droppers_truth").count())   # attendu : 405

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH t AS (
# MAGIC   SELECT 'v1' AS version, client_id, niveau FROM workspace.default.gold_risk_v1
# MAGIC   UNION ALL
# MAGIC   SELECT 'v2', client_id, niveau FROM workspace.default.gold_risk_v2
# MAGIC ),
# MAGIC c AS (
# MAGIC   SELECT t.version,
# MAGIC          SUM(CASE WHEN t.niveau = 'eleve' THEN 1 ELSE 0 END)                             AS flagges,
# MAGIC          SUM(CASE WHEN t.niveau = 'eleve' AND h.client_id IS NOT NULL THEN 1 ELSE 0 END) AS tp
# MAGIC   FROM t LEFT JOIN workspace.default.hidden_droppers_truth h USING (client_id)
# MAGIC   GROUP BY t.version
# MAGIC )
# MAGIC SELECT version, flagges, tp,
# MAGIC        ROUND(tp / NULLIF(flagges, 0), 3) AS precision,
# MAGIC        ROUND(tp / (SELECT COUNT(*) FROM workspace.default.hidden_droppers_truth), 3) AS recall
# MAGIC FROM c
# MAGIC ORDER BY version;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH j AS (
# MAGIC   SELECT r.client_id, r.niveau,
# MAGIC          (h.client_id IS NOT NULL)     AS est_dropper,
# MAGIC          pmod(hash(r.client_id), 2)    AS moitie
# MAGIC   FROM workspace.default.gold_risk_v2 r
# MAGIC   LEFT JOIN workspace.default.hidden_droppers_truth h USING (client_id)
# MAGIC ),
# MAGIC c AS (
# MAGIC   SELECT moitie,
# MAGIC          COUNT(*)                                                              AS clients,
# MAGIC          SUM(CASE WHEN est_dropper THEN 1 ELSE 0 END)                          AS droppers,
# MAGIC          SUM(CASE WHEN niveau = 'eleve' THEN 1 ELSE 0 END)                     AS flagges,
# MAGIC          SUM(CASE WHEN niveau = 'eleve' AND est_dropper THEN 1 ELSE 0 END)     AS tp
# MAGIC   FROM j GROUP BY moitie
# MAGIC )
# MAGIC SELECT moitie, clients, droppers, flagges, tp,
# MAGIC        ROUND(tp / NULLIF(flagges, 0), 3) AS precision,
# MAGIC        ROUND(tp / NULLIF(droppers, 0), 3) AS recall
# MAGIC FROM c
# MAGIC ORDER BY moitie;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT m.mois,
# MAGIC        ROUND(AVG(CASE WHEN h.client_id IS NOT NULL THEN m.nb_tx END), 2) AS tx_moy_droppers,
# MAGIC        ROUND(AVG(CASE WHEN h.client_id IS NULL     THEN m.nb_tx END), 2) AS tx_moy_autres
# MAGIC FROM workspace.default.gold_client_month_full m
# MAGIC LEFT JOIN workspace.default.hidden_droppers_truth h USING (client_id)
# MAGIC GROUP BY m.mois
# MAGIC ORDER BY m.mois;
