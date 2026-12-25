from datetime import date

import pytest

from src.alerts import build_alerts

SCORING_DATE = date(2025, 10, 1)
RISK = "client_id STRING, base DOUBLE, dernier_mois BIGINT, var_1m DOUBLE, niveau STRING"
FEATURES = "client_id STRING, jours_inactif INT, var_montant DOUBLE"


def alerts(spark, risk, features):
    df = build_alerts(spark.createDataFrame(risk, RISK), spark.createDataFrame(features, FEATURES), SCORING_DATE)
    return {r.client_id: r for r in df.collect()}


@pytest.mark.parametrize("last, days, amount, expected", [
    (4, 5, -0.1, "4 transactions en 09/2025, contre 12,3 par mois de 04/2025 à 06/2025 (-68 %)."),
    (1, 30, -0.1, "1 transaction en 09/2025, contre 12,3 par mois de 04/2025 à 06/2025 (-92 %). "
                  "Aucune transaction depuis 30 jours."),
    (0, 45, -0.62, "0 transaction en 09/2025, contre 12,3 par mois de 04/2025 à 06/2025 (-100 %). "
                   "Aucune transaction depuis 45 jours. Montants sur 3 mois : -62 %."),
    (4, None, None, "4 transactions en 09/2025, contre 12,3 par mois de 04/2025 à 06/2025 (-68 %)."),
])
def test_reason_uses_the_real_indicators(spark, last, days, amount, expected):
    base = 12.3333
    row = alerts(spark, [("A", base, last, (last - base) / base, "eleve")], [("A", days, amount)])["A"]
    assert row.raison == expected


def test_only_clients_at_risk_get_one_alert(spark):
    risk = [("A", 10.0, 2, -0.8, "eleve"), ("B", 10.0, 6, -0.4, "moyen"),
            ("C", 10.0, 10, 0.0, "faible"), ("D", 0.0, 0, None, "faible"), ("E", 10.0, 1, -0.9, "eleve")]
    features = [("A", 3, -0.2), ("B", 3, -0.2), ("C", 3, 0.0)]   # E has no features
    result = alerts(spark, risk, features)
    assert {c: r.niveau for c, r in result.items()} == {"A": "eleve", "B": "moyen", "E": "eleve"}
    assert result["E"].raison.startswith("1 transaction en 09/2025")
    assert result["A"].scoring_date == SCORING_DATE
