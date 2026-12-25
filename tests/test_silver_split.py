from src.silver_cleaning import flag_rejects, split_rejects, type_transactions

BRONZE = "tx_id STRING, compte_id STRING, date STRING, montant_mad STRING, solde_apres STRING"
ROWS = [
    ("T1", "CP1", "2025-01-05", "10.5", "100"),
    ("T1", "CP1", "2025-01-05", "10.5", "100"),   # duplicate
    ("T2", "CP1", "05/01/2025", "20", "120"),
    ("T3", "CP1", "2025-01-05", None, "120"),
    ("T4", "CP9", "2025-01-05", "5", "120"),
]


def split(spark):
    # CP1 is listed twice: the join must not duplicate its transactions
    comptes = spark.createDataFrame([("CP1",), ("CP1",)], "compte_id STRING")
    return split_rejects(flag_rejects(type_transactions(spark.createDataFrame(ROWS, BRONZE)), comptes))


def test_each_transaction_is_valid_or_rejected_once(spark):
    valid, rejects = split(spark)
    assert sorted(r.tx_id for r in valid.collect()) == ["T1", "T2"]
    assert sorted(r.tx_id for r in rejects.collect()) == ["T3", "T4"]


def test_valid_rows_keep_only_typed_columns(spark):
    valid, _ = split(spark)
    assert dict(valid.dtypes) == {"tx_id": "string", "compte_id": "string", "date": "date",
                                  "montant_mad": "double", "solde_apres": "double"}


def test_rejects_keep_the_reason_and_the_raw_values(spark):
    _, rejects = split(spark)
    assert {"motif", "montant_brut", "date_brute"} <= set(rejects.columns)
