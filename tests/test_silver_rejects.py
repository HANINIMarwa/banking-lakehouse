import pytest

from src.silver_cleaning import flag_rejects, type_transactions

BRONZE = "tx_id STRING, compte_id STRING, date STRING, montant_mad STRING, solde_apres STRING"


def flag(spark, *rows):
    comptes = spark.createDataFrame([("CP1",), ("CP2",)], "compte_id STRING")
    return flag_rejects(type_transactions(spark.createDataFrame(list(rows), BRONZE)), comptes)


@pytest.mark.parametrize("compte, day, amount, reason", [
    ("CP1", "2025-01-05", "10.5", None),
    ("CP1", "2025-01-05", None, "montant_manquant"),
    ("CP1", "2025-01-05", "abc", "montant_invalide"),
    ("CP1", "2025-01-05", "NaN", "montant_invalide"),
    ("CP1", "2025-01-05", "0", "montant_nul"),
    ("CP1", "2025-01-05", "-5", "montant_nul"),
    ("CP1", "2025-02-30", "10.5", "date_invalide"),
    ("CP1", None, "10.5", "date_invalide"),
    ("CP9", "2025-01-05", "10.5", "compte_inconnu"),
])
def test_reject_reason(spark, compte, day, amount, reason):
    assert flag(spark, ("T1", compte, day, amount, "100")).first().motif == reason


def test_first_reason_wins(spark):
    row = flag(spark, ("T1", "CP9", "hier", "abc", "100")).first()
    assert row.motif == "montant_invalide"
    assert (row.montant_brut, row.date_brute) == ("abc", "hier")


def test_unreadable_balance_does_not_reject_the_row(spark):
    row = flag(spark, ("T1", "CP1", "2025-01-05", "10.5", "xx")).first()
    assert (row.motif, row.solde_apres) == (None, None)
