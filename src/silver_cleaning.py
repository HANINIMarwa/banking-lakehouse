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
