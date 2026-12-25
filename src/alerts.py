"""Alerts for the bank advisers: who is at risk, and why."""
from pyspark.sql import functions as F


def clients_at_risk(risk_v2, features):
    """One row per client flagged by the v2 score, with the indicators behind the score."""
    return (risk_v2.filter(F.col("niveau").isin("eleve", "moyen"))
            .join(features.select("client_id", "jours_inactif", "var_montant"), "client_id", "left")
            .select("client_id", "niveau", "dernier_mois", F.col("base").alias("moyenne_avant"),
                    F.col("var_1m").alias("variation"), "jours_inactif", "var_montant"))
