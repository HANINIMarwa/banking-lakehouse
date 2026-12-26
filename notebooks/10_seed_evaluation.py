# Databricks notebook source
# MAGIC %md
# MAGIC # 10 - Evaluation on another seed
# MAGIC Applies the v2 rule and the models **already trained** in 08_churn_model to a new dataset. Nothing is trained or adjusted here: same rule, same models, same thresholds.
# MAGIC
# MAGIC Before: run `data_generator/generate_data.py` with the same `seed` (not 42).
# MAGIC
# MAGIC Parameters: `seed`, and the MLflow run IDs of the two models trained by 08_churn_model.
# MAGIC Reads: the files in `raw/seed_<seed>/`, gold_client_month_full and gold_risk_v2. Writes: gold_seed_comparison only.

# COMMAND ----------

import os, sys
from datetime import date

import mlflow
import pandas as pd

sys.path.append(os.path.abspath(".."))   # repository root, to import src
from src.churn_model import build_features, evaluate, make_labels, pr_auc_gain, rule_v2, split_clients, verdict
from src.gold import client_month_full_sql, client_month_sql, risk_v2_sql
from src.seed_evaluation import check_reproduced, compare_seeds
from src.silver_cleaning import flag_rejects, split_rejects, type_transactions

dbutils.widgets.text("seed", "43")
dbutils.widgets.text("logistic_regression_run_id", "")
dbutils.widgets.text("gradient_boosting_run_id", "")
seed = int(dbutils.widgets.get("seed"))
if seed == 42:
    raise ValueError("seed 42 is the dataset used to train the models, choose another one")

models, thresholds, saved = {}, {}, {}
for name in ["logistic_regression", "gradient_boosting"]:
    run_id = dbutils.widgets.get(f"{name}_run_id").strip()
    if not run_id:
        raise ValueError(f"{name}_run_id is empty: copy it from the MLflow run of 08_churn_model")
    run = mlflow.get_run(run_id)
    models[name] = mlflow.sklearn.load_model(f"runs:/{run_id}/model")
    thresholds[name] = float(run.data.params["threshold"])
    saved[name] = run.data.metrics
    scoring_date = date.fromisoformat(run.data.params["scoring_date"])
print("thresholds:", thresholds, "scoring_date:", scoring_date)

# COMMAND ----------

def results(monthly, risk_v2, droppers, clients=None):
    """Metrics of the rule and of the models, on all the clients or on a part of them."""
    features = build_features(monthly, scoring_date)
    labels = make_labels(features.index, droppers)
    clients = list(features.index) if clients is None else clients(labels)
    flagged, rule_score = rule_v2(risk_v2, clients)
    metrics, scores = {"rule_v2": evaluate(labels[clients], flagged, rule_score)}, {"rule_v2": rule_score}
    for name, model in models.items():
        scores[name] = model.predict_proba(features.loc[clients])[:, 1]
        metrics[name] = evaluate(labels[clients], (scores[name] >= thresholds[name]).astype(int), scores[name])
    return metrics, scores, labels[clients]

# COMMAND ----------

# Old seed: only the test clients, never seen by the models
RAW = "/Volumes/workspace/default/raw/"
old, _, _ = results(spark.table("workspace.default.gold_client_month_full").toPandas(),
                    spark.table("workspace.default.gold_risk_v2").toPandas(),
                    pd.read_csv(RAW + "_hidden_droppers.csv")["client_id"],
                    clients=lambda labels: split_clients(labels)[1])
for name in models:
    check_reproduced(name, saved[name], old[name])
print("the loaded models give the metrics saved in MLflow")

# The rule learns nothing, so it can also be compared on all the clients
risk_old = spark.table("workspace.default.gold_risk_v2").toPandas().sort_values("client_id")
labels_old = make_labels(pd.Index(risk_old["client_id"]), pd.read_csv(RAW + "_hidden_droppers.csv")["client_id"])
old["rule_v2_all_clients"] = evaluate(labels_old, *rule_v2(risk_old, list(labels_old.index)))

# COMMAND ----------

# New seed: same cleaning and same rules, in temporary views
def read_raw(name):
    return spark.read.csv(f"{RAW}seed_{seed}/{name}.csv", header=True)

valid, rejects = split_rejects(flag_rejects(type_transactions(read_raw("transactions")), read_raw("comptes")))
valid.createOrReplaceTempView("seed_transactions")
read_raw("comptes").dropDuplicates(["compte_id"]).createOrReplaceTempView("seed_comptes")
read_raw("clients").dropDuplicates(["client_id"]).createOrReplaceTempView("seed_clients")
spark.sql(client_month_sql("seed_transactions", "seed_comptes")).createOrReplaceTempView("seed_client_month")

# createDataFrame: computed once, then used by the rule and by the models
monthly = spark.sql(client_month_full_sql("seed_client_month", "seed_clients", scoring_date)).toPandas()
spark.createDataFrame(monthly[["client_id", "mois", "nb_tx"]]).createOrReplaceTempView("seed_client_month_full")
risk_v2 = spark.sql(risk_v2_sql("seed_client_month_full", scoring_date)).toPandas()

# Every client is new for the models, so all of them are used
new, scores, labels = results(monthly, risk_v2, pd.read_csv(f"{RAW}seed_{seed}/_hidden_droppers.csv")["client_id"])
new["rule_v2_all_clients"] = new["rule_v2"]
print("new seed:", len(labels), "clients,", labels.sum(), "droppers")
for name in models:
    low, high = pr_auc_gain(labels, scores[name], scores["rule_v2"])
    print(verdict(name, low, high))

# COMMAND ----------

comparison = compare_seeds(old, new)
comparison.insert(0, "seed", seed)
comparison = spark.createDataFrame(comparison)
comparison.write.format("delta").mode("overwrite").saveAsTable("workspace.default.gold_seed_comparison")
display(comparison)
print({name: (m["flagged"], m["true_positives"]) for name, m in new.items()})
