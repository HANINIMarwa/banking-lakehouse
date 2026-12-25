"""Quality figures of each Silver load, kept in a history table."""

SCHEMA = """
    run_at TIMESTAMP, load STRING, rows_read BIGINT, duplicates BIGINT,
    rows_valid BIGINT, rows_rejected BIGINT, rejects_by_reason MAP<STRING, BIGINT>,
    reject_rate DOUBLE, max_reject_rate DOUBLE, status STRING
"""


def count_reasons(flagged):
    """Return (valid rows, {reason: rejected rows}) from the rows flagged with a motif."""
    counts = {r["motif"]: r["count"] for r in flagged.groupBy("motif").count().collect()}
    return counts.pop(None, 0), counts


def quality_run(run_at, load, rows_read, valid, reasons, max_reject_rate):
    """One line of the history. The reject rate does not count the duplicates."""
    rejected = sum(reasons.values())
    checked = valid + rejected
    rate = rejected / checked if checked else 0.0
    return {
        "run_at": run_at,
        "load": load,
        "rows_read": rows_read,
        "duplicates": rows_read - checked,
        "rows_valid": valid,
        "rows_rejected": rejected,
        "rejects_by_reason": reasons,
        "reject_rate": rate,
        "max_reject_rate": max_reject_rate,
        "status": "stopped" if rate > max_reject_rate else "ok",
    }


def save_run(spark, run, table):
    """Add the run to the history. The previous runs are never changed."""
    (spark.createDataFrame([run], SCHEMA)
     .write.format("delta").mode("append").saveAsTable(table))
