# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze : ingestion brute
# MAGIC
# MAGIC Charge les CSV du Volume tels quels en tables Delta, avec le fichier source et l'heure de chargement.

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

def to_bronze(name):
    df = (spark.read.csv(f"/Volumes/workspace/default/raw/{name}.csv", header=True)
          .withColumn("source_file", F.col("_metadata.file_path"))
          .withColumn("loaded_at", F.current_timestamp()))
    df.write.format("delta").mode("overwrite").saveAsTable(f"workspace.default.bronze_{name}")

for t in ["clients", "comptes", "transactions"]:
    to_bronze(t)
    print(t, spark.table(f"workspace.default.bronze_{t}").count())
