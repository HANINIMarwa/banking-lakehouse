# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Risk score (v1 and v2)
# MAGIC Reads: gold_features, gold_client_month_full. Writes: gold_risk, gold_risk_v1, gold_risk_v2.
# MAGIC Parameter: scoring_date (default 2025-10-01). Only months before this date are used.

# COMMAND ----------

from datetime import date

# Use the same value as in 03_gold
dbutils.widgets.text("scoring_date", "2025-10-01")
scoring_date = date.fromisoformat(dbutils.widgets.get("scoring_date"))
if scoring_date.day != 1:
    raise ValueError(f"scoring_date must be the first day of a month, got {scoring_date}")
print("scoring_date:", scoring_date)

# The grid built by 03_gold starts 9 months before its scoring_date
gold_date = spark.sql("""
    SELECT add_months(MIN(mois), 9) AS d FROM workspace.default.gold_client_month_full
""").first()["d"]
if gold_date != scoring_date:
    raise ValueError(f"Gold tables were built for {gold_date}: run 03_gold with scoring_date={scoring_date}")

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.default.gold_risk AS
# MAGIC WITH s AS (
# MAGIC   SELECT client_id, var_freq, var_montant, jours_inactif,
# MAGIC          CASE WHEN var_freq    <= -0.5 THEN 2 ELSE 0 END AS p_freq,
# MAGIC          CASE WHEN var_montant <= -0.5 THEN 1 ELSE 0 END AS p_montant,
# MAGIC          CASE WHEN jours_inactif > 30  THEN 2 ELSE 0 END AS p_inactif
# MAGIC   FROM workspace.default.gold_features
# MAGIC )
# MAGIC SELECT *, p_freq + p_montant + p_inactif AS score,
# MAGIC   CASE WHEN p_freq + p_montant + p_inactif >= 3 THEN 'eleve'
# MAGIC        WHEN p_freq + p_montant + p_inactif = 2  THEN 'moyen'
# MAGIC        ELSE 'faible' END AS niveau
# MAGIC FROM s;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.default.gold_risk_v1 AS
# MAGIC SELECT * FROM workspace.default.gold_risk;

# COMMAND ----------

# Last complete month compared with the average of months -6 to -4 (April-June by default)
spark.sql(f"""
CREATE OR REPLACE TABLE workspace.default.gold_risk_v2 AS
WITH f AS (
  SELECT client_id,
         AVG(CASE WHEN mois BETWEEN add_months(DATE'{scoring_date}', -6)
                                AND add_months(DATE'{scoring_date}', -4) THEN nb_tx END) AS base,
         MAX(CASE WHEN mois = add_months(DATE'{scoring_date}', -1) THEN nb_tx END)       AS dernier_mois
  FROM workspace.default.gold_client_month_full
  GROUP BY client_id
),
g AS (
  SELECT *, (dernier_mois - base) / NULLIF(base, 0) AS var_1m FROM f
)
SELECT *,
       CASE WHEN base >= 3 AND var_1m <= -0.5 THEN 'eleve'
            WHEN base >= 3 AND var_1m <= -0.3 THEN 'moyen'
            ELSE 'faible' END AS niveau
FROM g
""")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'v1' AS version, COUNT(*) AS clients FROM workspace.default.gold_risk_v1
# MAGIC UNION ALL
# MAGIC SELECT 'v2', COUNT(*) FROM workspace.default.gold_risk_v2;
