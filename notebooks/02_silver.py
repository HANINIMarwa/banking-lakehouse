# Databricks notebook source
# MAGIC %md
# MAGIC # Silver : nettoyage et rejets
# MAGIC
# MAGIC Dédoublonne, type les colonnes, unifie les formats de date et isole les transactions invalides dans `silver_rejects` avec leur motif.

# COMMAND ----------

from pyspark.sql import functions as F

bt = spark.table("workspace.default.bronze_transactions")

# try_cast returns NULL for an impossible date, where to_date fails in ANSI mode.
# Only yyyy-MM-dd and dd/MM/yyyy are accepted.
PARSED_DATE = """
    try_cast(CASE
        WHEN date RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' THEN date
        WHEN date RLIKE '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
            THEN concat_ws('-', substr(date, 7, 4), substr(date, 4, 2), substr(date, 1, 2))
    END AS DATE)
"""

def parsed_double(name):
    """Number, or NULL if the text is not a finite number (abc, NaN, Infinity)."""
    value = f"try_cast({name} AS DOUBLE)"
    return F.expr(f"CASE WHEN abs({value}) < double('Infinity') THEN {value} END")

typed = (bt.dropDuplicates(["tx_id"])
    .withColumn("montant_brut", F.col("montant_mad"))   # raw text, kept to explain a reject
    .withColumn("date_brute", F.col("date"))
    .withColumn("date", F.expr(PARSED_DATE))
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
