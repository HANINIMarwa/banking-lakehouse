# Databricks notebook source
# MAGIC %md
# MAGIC # Silver : nettoyage et rejets
# MAGIC
# MAGIC Dédoublonne, type les colonnes, unifie les formats de date et isole les transactions invalides dans `silver_rejects` avec leur motif.
# MAGIC
# MAGIC Parameter `month`: empty = full load, `2025-01` = merge the transactions of this month only. Use the same value as in 01_bronze.
# MAGIC
# MAGIC Each load adds one row to `quality_runs`. Parameter `max_reject_rate`: above this rate (default 0.02 = 2 %), the notebook stops before writing Silver.

# COMMAND ----------

import os, sys
from datetime import datetime, timezone
from pyspark.sql import functions as F

sys.path.append(os.path.abspath(".."))   # repository root, to import src
from src.incremental import check_month, in_month, merge_silver
from src.quality import count_reasons, parse_rate, quality_run, save_run, stop_if_too_many_rejects
from src.silver_cleaning import flag_rejects, split_rejects, type_transactions

dbutils.widgets.text("month", "")
month = dbutils.widgets.get("month").strip()
if month:
    check_month(month)
print("load:", month or "full")

dbutils.widgets.text("max_reject_rate", "0.02")
max_reject_rate = parse_rate(dbutils.widgets.get("max_reject_rate"))

bt = spark.table("workspace.default.bronze_transactions")
if month:
    bt = bt.filter(in_month(month))

typed = type_transactions(bt)

print(typed.count())
typed.printSchema()

# COMMAND ----------

print(typed.filter(F.col("date").isNull()).count())   # rejected below as date_invalide

# COMMAND ----------

flagged = flag_rejects(typed, spark.table("workspace.default.bronze_comptes"))
silver_tx, rejects = split_rejects(flagged)

valid, reasons = count_reasons(flagged)
run = quality_run(datetime.now(timezone.utc), month or "full", bt.count(), valid, reasons, max_reject_rate)
save_run(spark, run, "workspace.default.quality_runs")
print(run)
stop_if_too_many_rejects(run)   # the run is saved first, so a stopped load is in the history too

# COMMAND ----------

if month:
    merge_silver(silver_tx, rejects,
                 "workspace.default.silver_transactions", "workspace.default.silver_rejects")
else:
    silver_tx.write.format("delta").mode("overwrite").saveAsTable("workspace.default.silver_transactions")
    # overwriteSchema: the raw columns are new in an existing silver_rejects table
    (rejects.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
     .saveAsTable("workspace.default.silver_rejects"))

silver_clients = (spark.table("workspace.default.bronze_clients")
                  .withColumn("segment", F.lower("segment"))      # PME / pme / pme -> pme
                  .dropDuplicates(["client_id"]))
silver_clients.write.format("delta").mode("overwrite").saveAsTable("workspace.default.silver_clients")

silver_comptes = spark.table("workspace.default.bronze_comptes").dropDuplicates(["compte_id"])
silver_comptes.write.format("delta").mode("overwrite").saveAsTable("workspace.default.silver_comptes")

# COMMAND ----------

for t in ["silver_transactions", "silver_rejects", "silver_clients", "silver_comptes"]:
    print(t, spark.table(f"workspace.default.{t}").count())

spark.table("workspace.default.silver_rejects").groupBy("motif").count().show()
