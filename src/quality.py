"""Quality figures of each Silver load, kept in a history table."""


def count_reasons(flagged):
    """Return (valid rows, {reason: rejected rows}) from the rows flagged with a motif."""
    counts = {r["motif"]: r["count"] for r in flagged.groupBy("motif").count().collect()}
    return counts.pop(None, 0), counts
