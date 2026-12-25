# Databricks notebook source
# MAGIC %md
# MAGIC # Gold : agrégats et indicateurs
# MAGIC
# MAGIC Agrège par client et par mois, complète les mois sans activité, puis calcule les indicateurs de risque de départ (variation de fréquence et de montant, jours d'inactivité).

# COMMAND ----------

import os, sys
from datetime import date

sys.path.append(os.path.abspath(".."))   # repository root, to import src
from src.gold import client_month_full_sql, client_month_sql

# Clients are scored on this date, using only the months before it
dbutils.widgets.text("scoring_date", "2025-10-01")
scoring_date = date.fromisoformat(dbutils.widgets.get("scoring_date"))
if scoring_date.day != 1:
    raise ValueError(f"scoring_date must be the first day of a month, got {scoring_date}")
print("scoring_date:", scoring_date)

# COMMAND ----------

spark.sql("CREATE OR REPLACE TABLE workspace.default.gold_client_month AS " + client_month_sql(
    "workspace.default.silver_transactions", "workspace.default.silver_comptes"))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS lignes, COUNT(DISTINCT client_id) AS clients, MIN(mois), MAX(mois)
# MAGIC FROM workspace.default.gold_client_month;

# COMMAND ----------

# 12 months: 9 before scoring_date, then 3 more that are only used for evaluation
spark.sql("CREATE OR REPLACE TABLE workspace.default.gold_client_month_full AS " + client_month_full_sql(
    "workspace.default.gold_client_month", "workspace.default.silver_clients", scoring_date))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS lignes, COUNT(DISTINCT client_id) AS clients FROM workspace.default.gold_client_month_full;

# COMMAND ----------

# Last 3 complete months before scoring_date, compared with the 3 months before them
spark.sql(f"""
CREATE OR REPLACE TABLE workspace.default.gold_features AS
WITH roll AS (
  SELECT client_id, mois,
         SUM(nb_tx)     OVER w AS nb3,
         SUM(total_mad) OVER w AS mad3
  FROM workspace.default.gold_client_month_full
  WINDOW w AS (PARTITION BY client_id ORDER BY mois
               ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
),
cmp AS (
  SELECT client_id, mois, nb3, mad3,
         LAG(nb3, 3)  OVER (PARTITION BY client_id ORDER BY mois) AS nb3_prev,
         LAG(mad3, 3) OVER (PARTITION BY client_id ORDER BY mois) AS mad3_prev
  FROM roll
),
last_tx AS (
  SELECT client_id, MAX(derniere_tx) AS derniere_tx
  FROM workspace.default.gold_client_month_full
  WHERE mois < DATE'{scoring_date}'
  GROUP BY client_id
)
SELECT c.client_id, c.nb3, c.nb3_prev, c.mad3, c.mad3_prev,
       (c.nb3  - c.nb3_prev)  / NULLIF(c.nb3_prev, 0)  AS var_freq,
       (c.mad3 - c.mad3_prev) / NULLIF(c.mad3_prev, 0) AS var_montant,
       datediff(DATE'{scoring_date}', l.derniere_tx)       AS jours_inactif
FROM cmp c
JOIN last_tx l USING (client_id)
WHERE c.mois = add_months(DATE'{scoring_date}', -1)
""")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS clients,
# MAGIC        ROUND(AVG(var_freq), 2) AS var_freq_moy,
# MAGIC        SUM(CASE WHEN var_freq <= -0.5 THEN 1 ELSE 0 END) AS freq_en_chute,
# MAGIC        SUM(CASE WHEN jours_inactif > 30 THEN 1 ELSE 0 END) AS inactifs_30j
# MAGIC FROM workspace.default.gold_features;
