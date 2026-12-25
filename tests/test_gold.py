from datetime import date

from src.gold import client_month_full_sql, client_month_sql, risk_v2_sql

SCORING_DATE = date(2025, 10, 1)


def test_activity_has_one_row_per_client_and_month(spark):
    spark.sql("SELECT 'P1' AS compte_id, DATE'2025-09-05' AS date, 10.0D AS montant_mad "
              "UNION ALL SELECT 'P2', DATE'2025-09-20', 5.0D").createOrReplaceTempView("t_tx")
    spark.sql("SELECT 'P1' AS compte_id, 'A' AS client_id UNION ALL SELECT 'P2', 'A'").createOrReplaceTempView("t_comptes")
    spark.sql("SELECT 'A' AS client_id UNION ALL SELECT 'B'").createOrReplaceTempView("t_clients")
    spark.sql(client_month_sql("t_tx", "t_comptes")).createOrReplaceTempView("t_month")
    rows = spark.sql(client_month_full_sql("t_month", "t_clients", SCORING_DATE)).collect()
    assert len(rows) == 24
    assert min(r.mois for r in rows) == date(2025, 1, 1) and max(r.mois for r in rows) == date(2025, 12, 1)
    assert [(r.client_id, r.nb_tx, r.total_mad) for r in rows if r.nb_tx > 0] == [("A", 2, 15.0)]


def test_v2_levels(spark):
    # client: usual activity from April to June, then September
    activity = {"stop": (10, 5), "watch": (10, 7), "stable": (10, 8), "small": (2, 0)}
    rows = [(c, date(2025, m, 1), usual if m < 9 else last if m == 9 else 0)
            for c, (usual, last) in activity.items() for m in range(1, 13)]
    spark.createDataFrame(rows, "client_id STRING, mois DATE, nb_tx BIGINT").createOrReplaceTempView("t_full")
    levels = {r.client_id: r.niveau for r in spark.sql(risk_v2_sql("t_full", SCORING_DATE)).collect()}
    assert levels == {"stop": "eleve", "watch": "moyen", "stable": "faible", "small": "faible"}
