"""Alerts for the bank advisers: who is at risk, and why."""
from pyspark.sql import functions as F


def clients_at_risk(risk_v2, features):
    """One row per client flagged by the v2 score, with the indicators behind the score."""
    return (risk_v2.filter(F.col("niveau").isin("eleve", "moyen"))
            .join(features.select("client_id", "jours_inactif", "var_montant"), "client_id", "left")
            .select("client_id", "niveau", "dernier_mois", F.col("base").alias("moyenne_avant"),
                    F.col("var_1m").alias("variation"), "jours_inactif", "var_montant"))


def percent(name):
    """Text such as -67 %."""
    return F.concat(F.round(F.col(name) * 100).cast("int").cast("string"), F.lit(" %"))


def activity_reason(scoring_date):
    """The drop measured by the v2 score, with the months that are compared."""
    day = F.lit(str(scoring_date)).cast("date")

    def month(shift):
        return F.date_format(F.add_months(day, shift), "MM/yyyy")

    noun = F.when(F.col("dernier_mois") > 1, " transactions en ").otherwise(" transaction en ")
    usual = F.regexp_replace(F.format_string("%.1f", F.col("moyenne_avant")), r"\.", ",")
    return F.concat(F.col("dernier_mois").cast("string"), noun, month(-1),
                    F.lit(", contre "), usual, F.lit(" par mois de "), month(-6), F.lit(" à "), month(-4),
                    F.lit(" ("), percent("variation"), F.lit(")."))


def inactivity_reason(min_days=30):
    """NULL if the client made a transaction in the last 30 days."""
    return F.when(F.col("jours_inactif") >= min_days,
                  F.concat(F.lit("Aucune transaction depuis "), F.col("jours_inactif").cast("string"),
                           F.lit(" jours.")))


def amount_reason(max_change=-0.3):
    """NULL if the amounts did not fall by 30 % or more."""
    return F.when(F.col("var_montant") <= max_change,
                  F.concat(F.lit("Montants sur 3 mois : "), percent("var_montant"), F.lit(".")))


def build_alerts(risk_v2, features, scoring_date):
    """Alerts with a readable reason. A missing indicator is not mentioned."""
    return (clients_at_risk(risk_v2, features)
            .withColumn("raison", F.concat_ws(" ", activity_reason(scoring_date),
                                              inactivity_reason(), amount_reason()))
            .withColumn("scoring_date", F.lit(str(scoring_date)).cast("date"))
            .select("scoring_date", "client_id", "niveau", "raison", "dernier_mois", "moyenne_avant",
                    "variation", "jours_inactif", "var_montant"))
