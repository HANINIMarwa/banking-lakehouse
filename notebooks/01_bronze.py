# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze : ingestion brute
# MAGIC
# MAGIC Charge les CSV du Volume tels quels en tables Delta, avec le fichier source et l'heure de chargement.
# MAGIC
# MAGIC Parameter `month`: empty = full load, `2025-01` = merge the transactions of this month only.

# COMMAND ----------

import os, sys

sys.path.append(os.path.abspath(".."))   # repository root, to import src
from src.incremental import check_month, in_month, merge_by_key

dbutils.widgets.text("month", "")
month = dbutils.widgets.get("month").strip()
if month:
    check_month(month)
print("load:", month or "full")

# COMMAND ----------

display(dbutils.fs.ls("/Volumes/workspace/default/raw/"))

# COMMAND ----------

df = spark.read.csv('dbfs:/Volumes/workspace/default/raw/clients.csv', header=True)
df.show(5)
df.printSchema()

# COMMAND ----------

from pyspark.sql import functions as F

df = (spark.read.csv("/Volumes/workspace/default/raw/clients.csv", header=True)
      .withColumn("source_file", F.col("_metadata.file_path"))   # d'où vient la ligne
      .withColumn("loaded_at", F.current_timestamp()))           # quand on l'a chargée

df.write.format("delta").mode("overwrite").saveAsTable("workspace.default.bronze_clients")

# COMMAND ----------

print(spark.table("workspace.default.bronze_clients").count())

# COMMAND ----------

from pyspark.sql import functions as F

def read_raw(name):
    return (spark.read.csv(f"/Volumes/workspace/default/raw/{name}.csv", header=True)
            .withColumn("source_file", F.col("_metadata.file_path"))
            .withColumn("loaded_at", F.current_timestamp()))

def to_bronze(name):
    read_raw(name).write.format("delta").mode("overwrite").saveAsTable(f"workspace.default.bronze_{name}")

for t in ["clients", "comptes", "transactions"]:
    if t == "transactions" and month:
        # MERGE keeps one row per tx_id: the raw duplicates are not copied, unlike in a full load
        merge_by_key(read_raw(t).filter(in_month(month)), "workspace.default.bronze_transactions")
    else:
        to_bronze(t)
    print(t, spark.table(f"workspace.default.bronze_{t}").count())
