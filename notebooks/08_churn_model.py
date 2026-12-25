# Databricks notebook source
# MAGIC %md
# MAGIC # 08 - Churn models
# MAGIC Trains a logistic regression and a gradient boosting model, then compares them with the v2 rule on the same test clients.
# MAGIC
# MAGIC Reads: gold_client_month_full, gold_risk_v2, `_hidden_droppers.csv`. Writes: gold_model_comparison and one MLflow run per method.
# MAGIC
# MAGIC Parameter: scoring_date (default 2025-10-01), same value as in 03_gold and 04_risk_score. The features only use the months before it.
# MAGIC The hidden list is the **label**. It is never a feature.

# COMMAND ----------

import os, sys
from datetime import date

import mlflow
import pandas as pd

sys.path.append(os.path.abspath(".."))   # repository root, to import src
from src.churn_model import (SEED, TEST_SHARE, build_features, build_models, choose_threshold,
                             evaluate, make_labels, pr_auc_gain, rule_v2, split_clients, verdict)

dbutils.widgets.text("scoring_date", "2025-10-01")
scoring_date = date.fromisoformat(dbutils.widgets.get("scoring_date"))

gold_date = spark.sql("""
    SELECT add_months(MIN(mois), 9) AS d FROM workspace.default.gold_client_month_full
""").first()["d"]
if gold_date != scoring_date:
    raise ValueError(f"Gold tables were built for {gold_date}: run 03_gold and 04_risk_score with scoring_date={scoring_date}")

# COMMAND ----------

monthly = spark.table("workspace.default.gold_client_month_full").toPandas()
features = build_features(monthly, scoring_date)

droppers = pd.read_csv("/Volumes/workspace/default/raw/_hidden_droppers.csv")["client_id"]
labels = make_labels(features.index, droppers)

train, test = split_clients(labels)
print("features:", list(features.columns))
print("train:", len(train), "clients,", labels[train].sum(), "droppers")
print("test: ", len(test), "clients,", labels[test].sum(), "droppers")

# COMMAND ----------

results = []
common = {"scoring_date": str(scoring_date), "test_share": TEST_SHARE, "seed": SEED,
          "train_clients": len(train), "test_clients": len(test)}

risk_v2 = spark.table("workspace.default.gold_risk_v2").toPandas()
rule_flagged, rule_score = rule_v2(risk_v2, test)
with mlflow.start_run(run_name="rule_v2"):
    metrics = evaluate(labels[test], rule_flagged, rule_score)
    mlflow.log_params(common)
    mlflow.log_metrics(metrics)
results.append({"method": "rule_v2", **metrics})

for name, model in build_models().items():
    with mlflow.start_run(run_name=name):
        threshold = choose_threshold(model, features.loc[train], labels[train])
        model.fit(features.loc[train], labels[train])
        probability = model.predict_proba(features.loc[test])[:, 1]
        metrics = evaluate(labels[test], (probability >= threshold).astype(int), probability)
        low, high = pr_auc_gain(labels[test], probability, rule_score)

        mlflow.log_params({**common, "threshold": threshold, "features": len(features.columns)})
        mlflow.log_metrics({**metrics, "pr_auc_gain_low": low, "pr_auc_gain_high": high})
        mlflow.set_tag("verdict", verdict(name, low, high))
        # cloudpickle: the default format of MLflow 3 refuses to load tree models
        mlflow.sklearn.log_model(model, "model", serialization_format="cloudpickle",
                                 input_example=features.loc[train].head(3))
    results.append({"method": name, **metrics})
    print(verdict(name, low, high))

# COMMAND ----------

comparison = spark.createDataFrame(pd.DataFrame(results))
comparison.write.format("delta").mode("overwrite").saveAsTable("workspace.default.gold_model_comparison")
display(comparison)
