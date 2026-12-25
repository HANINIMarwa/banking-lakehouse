"""Load the transactions one month at a time, so that a month can be run again safely."""
import re

from pyspark.sql import functions as F

from src.silver_cleaning import parsed_date


def check_month(month):
    """Return the month if it is written yyyy-MM, else raise an error."""
    if not re.fullmatch(r"[0-9]{4}-(0[1-9]|1[0-2])", month):
        raise ValueError(f"month must look like 2025-01, got {month!r}")
    return month


def in_month(month):
    """Condition: the raw date is in this month.

    A row with an unreadable date belongs to no month. It is selected every time,
    otherwise it would never reach silver_rejects.
    """
    day = parsed_date("date")
    return day.isNull() | (F.date_format(day, "yyyy-MM") == check_month(month))
