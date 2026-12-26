# banking-lakehouse

A banking data pipeline on Databricks that finds clients at risk of leaving and groups of clients linked by transfers. All data is **synthetic**: the tables are inspired by the Berka dataset from Kaggle, but no Kaggle data is used.

## How it works

1. **Generate:** scripts create clients, accounts, transactions and transfers, with errors added on purpose.
2. **Bronze:** the CSV files are copied as Delta tables, in full or one month at a time.
3. **Silver:** the data is cleaned, and invalid rows go to a separate table with the reason.
4. **Gold:** features are computed per client, then a rule gives a risk score and an alert with its reason.
5. **Evaluate:** the score is compared with a hidden list of clients whose activity falls.

## Results

| Risk score | Precision | Recall |
| --- | ---: | ---: |
| v1: last 3 months vs the 3 months before | 0.19 | 0.21 |
| v2: last month vs the April-June average | 0.39 | 0.42 |

- Two machine learning models do not clearly beat the v2 rule, so the rule stays the reference.
- On a second synthetic dataset, the v2 rule holds (0.37 and 0.42). The models rank clients better there, but do not find more droppers.
- Louvain and label propagation both find the 10 communities planted in the transfers.

These results say nothing about a real bank.

## Tools

Databricks, PySpark, Spark SQL, Delta Lake, scikit-learn, MLflow, NetworkX, pytest, GitHub Actions

## Run it

On Databricks Free Edition, open the repository as a Git folder and run in this order:

1. `data_generator/generate_data.py`, then `data_generator/generate_transfers.py`
2. `notebooks/01_bronze.py` to `notebooks/09_alerts.py`
3. `tests/data_quality_tests.py`

Unit tests on your computer (Java 11 or 17): `pip install -r requirements-dev.txt`, then `pytest`.

More: [docs/DETAILS.md](docs/DETAILS.md)
