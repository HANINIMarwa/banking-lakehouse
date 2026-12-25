"""Load the transactions one month at a time, so that a month can be run again safely."""
import re

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.silver_cleaning import parsed_date

# They change at each load, so they do not make a row different
TECHNICAL_COLUMNS = {"source_file", "loaded_at"}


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


def merge_by_key(source, table, key="tx_id"):
    """Insert the new rows and update the changed ones. Unchanged rows are not touched."""
    spark = source.sparkSession
    if not spark.catalog.tableExists(table):
        source.limit(0).write.format("delta").saveAsTable(table)
    compared = [c for c in source.columns if c not in TECHNICAL_COLUMNS | {key}]
    changed = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in compared)
    (DeltaTable.forName(spark, table).alias("t")
     .merge(source.dropDuplicates([key]).alias("s"), f"t.{key} <=> s.{key}")
     .whenMatchedUpdateAll(condition=changed)
     .whenNotMatchedInsertAll()
     .execute())


def remove_keys(source, table, key="tx_id"):
    """Delete from the table the keys that are present in source."""
    (DeltaTable.forName(source.sparkSession, table).alias("t")
     .merge(source.select(key).distinct().alias("s"), f"t.{key} <=> s.{key}")
     .whenMatchedDelete()
     .execute())


def merge_silver(valid, rejects, silver_table, rejects_table):
    """Merge both results. A corrected transaction leaves the table where it was before."""
    merge_by_key(valid, silver_table)
    merge_by_key(rejects, rejects_table)
    remove_keys(rejects, silver_table)
    remove_keys(valid, rejects_table)
