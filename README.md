# banking-lakehouse

A banking data pipeline on **Databricks** (PySpark, Spark SQL, Delta Lake) using the **Bronze / Silver / Gold** pattern. It loads the data in full or month by month, tracks its quality, builds a **churn-risk score** with **explained alerts**, compares it with machine learning models, and finds **client communities** from transfers.

> All data is **synthetic**, created by the generators in this repo. The structure (tables and columns) is inspired by the **Berka banking dataset** from Kaggle, but no Kaggle data is used. Results say nothing about a real bank.

## Architecture

```mermaid
flowchart LR
    G["Data generators<br/>(clients, accounts, transactions, transfers)"] --> B["BRONZE<br/>raw copy of the files"]
    B --> S["SILVER<br/>clean data<br/>+ rejected rows"]
    S --> Q["Quality history<br/>quality_runs"]
    S --> O["GOLD<br/>client features<br/>transfer graph"]
    O --> R["Risk score<br/>v1, v2"]
    O --> C["Communities<br/>Louvain, label propagation"]
    R --> A["Explained alerts<br/>gold_alerts"]
    O --> M["Churn models<br/>MLflow"]
    R --> E["Evaluation<br/>precision, recall"]
    C --> E
    M --> E
    H[("Hidden truth<br/>droppers, communities")] -.->|used only to evaluate| E
    H -.->|droppers: label only| M
```

| Layer | What it does |
| --- | --- |
| **Bronze** | Raw copy of the CSV files as Delta tables, in full or one month at a time. |
| **Silver** | Removes duplicates, fixes types and date formats. Invalid rows go to a `rejects` table with the reason (missing, non-convertible or zero amount, invalid date, unknown account). Each load is recorded in `quality_runs`. |
| **Gold** | Activity per client and month, risk features, the graph of transfers between clients, and the alerts. |

## Data

5,000 clients, 7,521 accounts, 533,200 transactions and 79,887 transfers. The generators add defects on purpose (duplicates, zero amounts, unknown accounts, mixed date formats) so that Silver has something to clean.

## Result 1: churn-risk score

About 8 % of clients are hidden "droppers" whose activity falls over time. The score never sees this list. It is only used to evaluate the score, and as the label of the models below.

| Score | Rule | Precision | Recall |
| --- | --- | ---: | ---: |
| v1 | Activity over 3 months vs the 3 months before | 0.19 | 0.21 |
| v2 | Last month vs the April-June average | 0.39 | 0.42 |

v2 is about 4.8 times better than random picking (base rate 8.1 %). The error analysis showed that droppers decline gradually, so a 3-month window hides the drop. Comparing the last month fixes it.

### Do machine learning models beat the rule?

`08_churn_model.py` trains a logistic regression and a gradient boosting model on 3,500 clients, and compares them with the v2 rule on the same 1,500 other clients (121 droppers). The features only use the months before `scoring_date`, and each threshold is chosen on the training clients. Every run is tracked in MLflow.

| Method | Precision | Recall | PR-AUC |
| --- | ---: | ---: | ---: |
| v2 rule | 0.36 | 0.36 | 0.31 |
| Logistic regression | 0.43 | 0.37 | 0.36 |
| Gradient boosting | 0.48 | 0.26 | 0.37 |

**The models do not clearly beat the v2 rule.** Their PR-AUC is higher, but the 95 % interval of the gain includes zero: -0.016 to +0.114 for the logistic regression, -0.003 to +0.127 for the gradient boosting. The rule stays the reference because it is simpler to explain.

The notebook also runs on Databricks, but the figures above come from a local run (Spark 3.5.4, scikit-learn 1.9.1). Another version of scikit-learn can change them slightly. The v2 figures differ from the first table because they only cover the test clients.

### Do the results hold on another dataset?

On a second dataset (seed 43, 5,000 new clients, 373 droppers, local run), the same models and thresholds rank clients better than the v2 rule: the 95 % interval of the PR-AUC gain is above zero for both (+0.021 to +0.101 for the logistic regression, +0.043 to +0.114 for the gradient boosting). At their thresholds, they do not find more droppers than the rule (152 and 120, against 156).

| Method | Metric | Seed 42 | Seed 43 | Gap |
| --- | --- | ---: | ---: | ---: |
| v2 rule | Precision | 0.361 | 0.372 | +0.011 |
| | Recall | 0.355 | 0.418 | +0.063 |
| | PR-AUC | 0.306 | 0.366 | +0.061 |
| Logistic regression | Precision | 0.429 | 0.433 | +0.004 |
| | Recall | 0.372 | 0.408 | +0.036 |
| | PR-AUC | 0.357 | 0.430 | +0.073 |
| Gradient boosting | Precision | 0.484 | 0.580 | +0.095 |
| | Recall | 0.256 | 0.322 | +0.066 |
| | PR-AUC | 0.370 | 0.448 | +0.078 |
| v2 rule, all clients | Precision | 0.392 | 0.372 | -0.020 |
| | Recall | 0.417 | 0.418 | +0.001 |
| | PR-AUC | 0.329 | 0.366 | +0.038 |

Seed 42 is measured on the 1,500 test clients, except in the last three metrics. Nothing was trained or adjusted for seed 43. Both datasets come from the same generator, so this says nothing about a real bank.

To run it: generate the data with `seed = 43` in `generate_data.py` (written apart, in `raw/seed_43/`), then run `10_seed_evaluation.py` with the MLflow run IDs of the two models trained by `08_churn_model.py`.

### Explained alerts

`09_alerts.py` writes one row in `gold_alerts` for each client at risk (level `eleve` or `moyen` of the v2 rule). The reason is a sentence built from the client's own figures, for example:

> 0 transaction en 09/2025, contre 15,3 par mois de 04/2025 à 06/2025 (-100 %). Aucune transaction depuis 38 jours. Montants sur 3 mois : -60 %.

An alert is a client to check, not a certainty: the precision of the v2 rule is 0.39.

## Result 2: communities in transfers

Clients are linked by transfers (5,000 nodes, 76,671 links). Louvain and label propagation both find the 10 planted communities (ARI 1.000). Connected components find only 1 group, because random transfers link everyone.

## Quality tests

`tests/data_quality_tests.py` runs 16 checks, for example: Silver + rejects = all transactions, no duplicate transaction ID, no orphan transaction, one risk score per client, and the sum of graph links equals the number of valid transfers.

The Silver cleaning, monthly load, quality history, churn models and alerts have their logic in `src/`, with unit tests on small datasets run by GitHub Actions on every push and pull request. To run them locally (Java 11 or 17 is required):

```
pip install -r requirements-dev.txt
pytest
```

## Run it

On Databricks Free Edition, open the repository as a **Git folder** (several notebooks import `src/`), then run in this order:

1. `data_generator/generate_data.py`
2. `data_generator/generate_transfers.py`
3. `notebooks/01_bronze.py` to `09_alerts.py`
4. `tests/data_quality_tests.py`

`03_gold.py`, `04_risk_score.py`, `08_churn_model.py` and `09_alerts.py` take a `scoring_date` parameter (default `2025-10-01`, first day of a month). Use the same value everywhere. The results above use the default.

### Quality history

Each run of `02_silver.py` adds one row to the `quality_runs` table: date, rows read, duplicates, valid rows, rejected rows by reason and reject rate. If the reject rate is above the `max_reject_rate` parameter (default `0.02`, which means 2 %), the notebook stops with a message and Silver is not changed. The stopped run is in the history too.

### Load one month at a time

`01_bronze.py` and `02_silver.py` take a `month` parameter. Leave it empty for a full load, or set it to a month such as `2025-01` (same value in both notebooks) to add only that month with a Delta `MERGE` on `tx_id`.

- Running the same month again changes nothing: known transactions are updated only if their content changed.
- Loading the 12 months gives the same Silver tables as a full load. Bronze differs on one point: a monthly load keeps one row per `tx_id`, a full load keeps the raw duplicates.
- A transaction with an unreadable date belongs to no month, so every monthly load checks it and sends it to `silver_rejects`.
- A transaction deleted from the CSV file stays in the tables. Run a full load to remove it.
