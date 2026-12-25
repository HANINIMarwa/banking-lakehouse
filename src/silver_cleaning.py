"""Cleaning rules for the Silver transactions."""
from pyspark.sql import functions as F


def parsed_date(name):
    """Date, or NULL if it is impossible or not in yyyy-MM-dd or dd/MM/yyyy.

    try_cast returns NULL where to_date fails in ANSI mode.
    """
    return F.expr(f"""
        try_cast(CASE
            WHEN {name} RLIKE '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}$' THEN {name}
            WHEN {name} RLIKE '^[0-9]{{2}}/[0-9]{{2}}/[0-9]{{4}}$'
                THEN concat_ws('-', substr({name}, 7, 4), substr({name}, 4, 2), substr({name}, 1, 2))
        END AS DATE)
    """)


def parsed_double(name):
    """Number, or NULL if the text is not a finite number (abc, NaN, Infinity)."""
    value = f"try_cast({name} AS DOUBLE)"
    return F.expr(f"CASE WHEN abs({value}) < double('Infinity') THEN {value} END")


def type_transactions(bronze):
    """One row per tx_id with typed columns. The raw amount and date are kept to explain a reject."""
    return (bronze.dropDuplicates(["tx_id"])
            .withColumn("montant_brut", F.col("montant_mad"))
            .withColumn("date_brute", F.col("date"))
            .withColumn("date", parsed_date("date"))
            .withColumn("montant_mad", parsed_double("montant_mad"))
            .withColumn("solde_apres", parsed_double("solde_apres")))


def flag_rejects(typed, comptes):
    """Add the column motif: the first reason to reject the row, or NULL if it is valid."""
    known = comptes.select("compte_id").distinct().withColumn("compte_ok", F.lit(True))
    return (typed.join(known, "compte_id", "left")
            .withColumn("motif",
                F.when(F.col("montant_brut").isNull(), "montant_manquant")
                 .when(F.col("montant_mad").isNull(), "montant_invalide")
                 .when(F.col("montant_mad") <= 0, "montant_nul")
                 .when(F.col("date").isNull(), "date_invalide")
                 .when(F.col("compte_ok").isNull(), "compte_inconnu")))


def split_rejects(flagged):
    """Return (valid rows, rejected rows). Every input row is in exactly one of them."""
    valid = (flagged.filter(F.col("motif").isNull())
             .drop("compte_ok", "motif", "montant_brut", "date_brute"))
    return valid, flagged.filter(F.col("motif").isNotNull())
