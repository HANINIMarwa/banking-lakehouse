# Databricks notebook source
# MAGIC %md
# MAGIC # 09 - Explained alerts
# MAGIC One alert per client at risk (v2 score: `eleve` or `moyen`), with a reason written from the client's own indicators.
# MAGIC
# MAGIC Reads: gold_risk_v2, gold_features, gold_client_month_full. Writes: gold_alerts.
# MAGIC Parameter: scoring_date (default 2025-10-01), same value as in 03_gold and 04_risk_score.

# COMMAND ----------

import os, sys
from datetime import date

sys.path.append(os.path.abspath(".."))   # repository root, to import src
from src.alerts import build_alerts

dbutils.widgets.text("scoring_date", "2025-10-01")
scoring_date = date.fromisoformat(dbutils.widgets.get("scoring_date"))

gold_date = spark.sql("""
    SELECT add_months(MIN(mois), 9) AS d FROM workspace.default.gold_client_month_full
""").first()["d"]
if gold_date != scoring_date:
    raise ValueError(f"Gold tables were built for {gold_date}: run 03_gold and 04_risk_score with scoring_date={scoring_date}")

# COMMAND ----------

alerts = build_alerts(spark.table("workspace.default.gold_risk_v2"),
                      spark.table("workspace.default.gold_features"), scoring_date)
alerts.write.format("delta").mode("overwrite").saveAsTable("workspace.default.gold_alerts")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT niveau, COUNT(*) AS clients FROM workspace.default.gold_alerts GROUP BY niveau ORDER BY niveau;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT client_id, niveau, raison FROM workspace.default.gold_alerts ORDER BY variation, moyenne_avant DESC, client_id LIMIT 10;
