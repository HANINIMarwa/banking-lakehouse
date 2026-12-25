# Databricks notebook source
# MAGIC %md
# MAGIC # Silver : nettoyage et rejets
# MAGIC
# MAGIC Dédoublonne, type les colonnes, unifie les formats de date et isole les transactions invalides dans `silver_rejects` avec leur motif.

# COMMAND ----------

import os, sys
from pyspark.sql import functions as F

sys.path.append(os.path.abspath(".."))   # repository root, to import src
from src.silver_cleaning import parsed_date, parsed_double

bt = spark.table("workspace.default.bronze_transactions")

typed = (bt.dropDuplicates(["tx_id"])
    .withColumn("montant_brut", F.col("montant_mad"))   # raw text, kept to explain a reject
    .withColumn("date_brute", F.col("date"))
    .withColumn("date", parsed_date("date"))
    .withColumn("montant_mad", parsed_double("montant_mad"))
    .withColumn("solde_apres", parsed_double("solde_apres")))

print(typed.count())
typed.printSchema()

# COMMAND ----------

print(typed.filter(F.col("date").isNull()).count())   # rejected below as date_invalide

# COMMAND ----------

comptes_ok = (spark.table("workspace.default.bronze_comptes")
              .select("compte_id").distinct()
              .withColumn("compte_ok", F.lit(True)))

flagged = typed.join(comptes_ok, "compte_id", "left")

# COMMAND ----------

flagged = flagged.withColumn("motif",
    F.when(F.col("montant_brut").isNull(), "montant_manquant")
     .when(F.col("montant_mad").isNull(), "montant_invalide")
     .when(F.col("montant_mad") <= 0, "montant_nul")
     .when(F.col("date").isNull(), "date_invalide")
     .when(F.col("compte_ok").isNull(), "compte_inconnu"))

silver_tx = flagged.filter(F.col("motif").isNull()).drop("compte_ok", "motif", "montant_brut", "date_brute")
rejects   = flagged.filter(F.col("motif").isNotNull())

print(silver_tx.count(), rejects.count(), silver_tx.count() + rejects.count())

# COMMAND ----------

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
