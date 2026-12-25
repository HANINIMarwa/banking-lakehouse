from datetime import datetime, timezone

import pytest

from src.quality import count_reasons, parse_rate, quality_run, save_run, stop_if_too_many_rejects

RUN_AT = datetime(2025, 10, 1, 8, 0, tzinfo=timezone.utc)


def make_run(max_reject_rate):
    return quality_run(RUN_AT, "2025-01", 102, 95, {"montant_nul": 4, "compte_inconnu": 1}, max_reject_rate)


def test_rows_are_counted_by_reason(spark):
    flagged = spark.createDataFrame(
        [("T1", None), ("T2", None), ("T3", "montant_nul"), ("T4", "date_invalide"), ("T5", "montant_nul")],
        "tx_id STRING, motif STRING")
    assert count_reasons(flagged) == (2, {"montant_nul": 2, "date_invalide": 1})


def test_run_figures():
    run = make_run(0.05)
    assert (run["rows_read"], run["duplicates"]) == (102, 2)
    assert (run["rows_valid"], run["rows_rejected"], run["reject_rate"]) == (95, 5, 0.05)


def test_empty_load_has_no_rejects():
    run = quality_run(RUN_AT, "2030-01", 0, 0, {}, 0.02)
    assert (run["reject_rate"], run["status"]) == (0.0, "ok")


def test_load_continues_at_the_threshold():
    run = make_run(0.05)
    assert run["status"] == "ok"
    stop_if_too_many_rejects(run)


def test_load_stops_above_the_threshold_with_a_clear_message():
    run = make_run(0.02)
    assert run["status"] == "stopped"
    with pytest.raises(ValueError) as error:
        stop_if_too_many_rejects(run)
    assert str(error.value) == (
        "Silver was not updated: 5.00% of the transactions are rejected (5 of 100), "
        "the maximum is 2.00%. Reasons: montant_nul: 4, compte_inconnu: 1")


@pytest.mark.parametrize("text", ["", "abc", "-0.1", "2", "nan"])
def test_invalid_threshold_is_refused(text):
    with pytest.raises(ValueError, match="between 0 and 1"):
        parse_rate(text)


def test_history_keeps_every_run(ansi_spark):
    table = "test_quality_runs"
    ansi_spark.sql(f"DROP TABLE IF EXISTS {table}")
    save_run(ansi_spark, make_run(0.05), table)
    save_run(ansi_spark, make_run(0.02), table)
    rows = ansi_spark.table(table).orderBy("status").collect()
    assert [r.status for r in rows] == ["ok", "stopped"]
    assert rows[0].rejects_by_reason == {"montant_nul": 4, "compte_inconnu": 1}
    assert rows[0].rows_read == 102
