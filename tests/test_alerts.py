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
