# banking-lakehouse

A **medallion** lakehouse (Bronze → Silver → Gold) on **Databricks Free Edition**, applied to **synthetic** banking data: clients, accounts and one year of transactions (2025). Column names and structure are inspired by the Berka banking dataset.

On top of the pipeline, a rule-based **churn-risk score** is built and evaluated against a hidden ground truth.

> **All data is synthetic.** Behaviours come from the generator, not from real customers. Results say nothing about a real bank.

## Goal

Spot clients who are likely to leave the bank from their activity. For each client the pipeline computes the change in transaction frequency and amounts, and the number of days of inactivity, then turns them into a risk level.

The generator secretly marks about 8 % of clients as "droppers": their activity falls from July, August or September. This list is written to `_hidden_droppers.csv` and is used **only for evaluation**. The pipeline never reads it.

## Architecture

```mermaid
flowchart LR
    G[Generator<br/>pandas] -->|CSV| V[(Volume<br/>workspace.default.raw)]
    V --> B[Bronze<br/>raw data]
    B --> S[Silver<br/>clean data + rejects]
    S --> O[Gold<br/>aggregates + features]
    O --> R[Risk score<br/>v1, v2]
    R --> E[Evaluation]
    V -. _hidden_droppers.csv<br/>evaluation only .-> E
```

| Layer | Role |
| --- | --- |
| **Bronze** | Raw copy of the CSV files as Delta tables, with the source file (`source_file`) and load time (`loaded_at`). |
| **Silver** | Deduplication, typing, unification of two date formats, segment normalisation. Invalid transactions go to a rejects table with the reason (`motif`). |
| **Gold** | Activity per client and month, a complete client x month grid, then per-client features and the risk score. |

Design choices:
- **Idempotent loads** (`mode("overwrite")`): re-running a notebook gives the same result.
- **Rejects are quarantined, not dropped**, so data quality stays auditable.
- **Complete client x month grid** (CROSS JOIN + LEFT JOIN + COALESCE), so `LAG` and rolling windows compare real calendar months even when a client has no transaction in a month.
- **Spark 4 ANSI mode**: dates are parsed behind a `when(rlike)` guard and divisions use `NULLIF`.

## Generated data

- 5,000 clients
- 7,521 accounts
- 533,200 transactions

The generator injects defects on purpose, which Silver must fix or reject: `dd/mm/yyyy` dates, null amounts, unknown accounts, duplicates, and a spelling variant of the segment (`PME` / `pme`).

## Tables

All tables are Delta tables in `workspace.default`.

| Table | Rows | Content |
| --- | ---: | --- |
| `bronze_clients` | 5,000 | Raw clients |
| `bronze_comptes` | 7,521 | Raw accounts |
| `bronze_transactions` | 535,866 | Raw transactions: 533,200 + 2,666 duplicates |
| `silver_clients` | 5,000 | Clients, lower-case segment |
| `silver_comptes` | 7,521 | Accounts |
| `silver_transactions` | 530,536 | Valid transactions, typed dates and amounts |
| `silver_rejects` | 2,664 | Rejected transactions: 1,600 `montant_nul`, 1,064 `compte_inconnu` |
| `gold_client_month` | 53,575 | Activity per client and month |
| `gold_client_month_full` | 60,000 | Complete grid, 5,000 clients x 12 months, months without activity set to 0 |
| `gold_features` | 5,000 | Per-client features at the end of September 2025 |
| `gold_risk_v1` | 5,000 | Baseline risk score |
| `gold_risk_v2` | 5,000 | Final risk score |

Silver check: 530,536 valid transactions + 2,664 rejects = 533,200, which is every transaction after removing duplicates.

### Features in `gold_features`

July to September 2025 is compared with the previous three months:

- `var_freq`: change in the number of transactions;
- `var_montant`: change in the total amount;
- `jours_inactif`: days between the last transaction (up to the end of September) and 1 October 2025.

## Risk score

| Version | Rule |
| --- | --- |
| **v1** (baseline) | Points: frequency change <= -50 % (2), amount change <= -50 % (1), inactive for more than 30 days (2). Level `eleve` from 3 points, `moyen` at 2. |
| **v2** (final) | Compares the **last month** (September 2025) with the April-June monthly average. `eleve` if the drop is at least 50 %, `moyen` if at least 30 %, only for clients with a baseline of at least 3 transactions per month. |

Only months before the scoring date (2025-10-01) are used.

## Evaluation

Evaluated against `_hidden_droppers.csv` (405 droppers out of 5,000 clients, a base rate of 8.1 %). A client flagged `eleve` counts as a positive.

| Version | Flagged | True positives | Precision | Recall |
| --- | ---: | ---: | ---: | ---: |
| v1 | 432 | 84 | 0.194 | 0.207 |
| v2 | 431 | 169 | 0.392 | 0.417 |

v2 is about 4.8 times better than picking clients at random.

**Stability check.** Splitting clients in two halves (hash of `client_id`) gives a precision of 0.395 and 0.389, and a recall of 0.455 and 0.382.

### What I learned

Error analysis showed that droppers do not fall at once: their average activity goes from about 9 transactions per month before July to 4.7 in September and about 1 in December. On the scoring date, a 3-month window dilutes the recent drop to about -25 % on average, so a -50 % threshold cannot catch most droppers. Comparing the **last month** with a baseline fixes the lag. Ignoring clients with a very low baseline volume also helps, because relative changes on tiny volumes are noisy.

## Data quality tests

`tests/data_quality_tests.py` runs 12 assertions, including:

- the client x month grid is complete (60,000 rows);
- `gold_risk_v2` has exactly one row per client and valid levels only;
- Silver + rejects = 533,200 (no row lost or created between Bronze and Silver);
- `tx_id` is unique in Silver, there is no orphan transaction and no null amount;
- the rejects table only contains the two expected reasons;
- no transaction is both accepted and rejected.

Row counts are hard-coded for the dataset as generated here (seed 42).

## Run the project

1. Create a **Databricks Free Edition** account.
2. Import the notebooks into the workspace: *Workspace → Import*, or *Create → Git folder* with the URL of this repository.
3. Run them in this order on serverless compute:
   1. `data_generator/generate_data.py`: creates the volume `workspace.default.raw` and writes the CSV files;
   2. `notebooks/01_bronze.py`;
   3. `notebooks/02_silver.py`;
   4. `notebooks/03_gold.py`;
   5. `notebooks/04_risk_score.py`;
   6. `notebooks/05_evaluation.py`;
   7. `tests/data_quality_tests.py`.

The notebooks use the `workspace` catalog and the `default` schema, which exist by default in Databricks Free Edition. No CSV is versioned: the generator recreates them on every run.

## Repository structure

```
data_generator/   Synthetic data generator (Databricks notebook)
notebooks/        Pipeline and scoring: 01_bronze, 02_silver, 03_gold, 04_risk_score, 05_evaluation
tests/            Data quality tests
```

## Known limitations

- **Synthetic data**: the decline pattern comes from the generator, so these metrics will not transfer to a real bank.
- **Optimistic metrics**: the v2 window and thresholds were chosen while looking at the same labels used for evaluation. A cleaner protocol would choose them on a separate set of clients.
- **Rule-based score**: nothing is learned. A supervised model with a proper train/test split is a natural next step.
- **`categorie` and `sens` are drawn independently**: a "salary" transaction can therefore be a debit.
