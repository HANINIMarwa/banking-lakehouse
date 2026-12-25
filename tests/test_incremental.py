import pytest

from src.incremental import check_month, in_month, merge_by_key, merge_silver
from src.silver_cleaning import flag_rejects, split_rejects, type_transactions

BRONZE = "tx_id STRING, compte_id STRING, date STRING, montant_mad STRING, solde_apres STRING"
MONTHS = [f"2025-{m:02d}" for m in range(1, 13)]
ROWS = [(f"T{m}", "CP1", f"2025-{m:02d}-10", str(m * 10), "100") for m in range(1, 13)] + [
    ("T1", "CP1", "2025-01-10", "10", "100"),     # duplicate
    ("T20", "CP1", "15/02/2025", "7.5", "100"),   # other date format
    ("T21", "CP1", "2025-03-05", "0", "100"),
    ("T22", "CP9", "2025-04-05", "5", "100"),
    ("T23", "CP1", "2025-02-30", "5", "100"),     # in no month
    ("T24", "CP1", None, "5", "100"),
]


@pytest.fixture
def tables(ansi_spark):
    spark = ansi_spark
    names = ["inc_bronze", "inc_silver", "inc_rejects"]
    for name in names:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
    yield names
    for name in names:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def clean(spark, bronze):
    comptes = spark.createDataFrame([("CP1",)], "compte_id STRING")
    return split_rejects(flag_rejects(type_transactions(bronze), comptes))


def load_month(spark, rows, month, tables):
    bronze, silver, rejects = tables
    raw = spark.createDataFrame(rows, BRONZE)
    merge_by_key(raw.filter(in_month(month)), bronze)
    merge_silver(*clean(spark, spark.table(bronze).filter(in_month(month))), silver, rejects)


def content(df):
    return sorted(map(str, df.select(sorted(df.columns)).collect()))


@pytest.mark.parametrize("month", ["", "2025", "2025-13", "2025-1", "01/2025", "2025-01-01"])
def test_invalid_month_is_refused(month):
    with pytest.raises(ValueError, match="month must look like"):
        check_month(month)


def test_a_month_selects_both_formats_and_unreadable_dates(spark):
    rows = spark.createDataFrame(ROWS, BRONZE).filter(in_month("2025-02")).collect()
    assert sorted(r.tx_id for r in rows) == ["T2", "T20", "T23", "T24"]


def test_same_month_twice_changes_nothing(ansi_spark, tables):
    spark = ansi_spark
    load_month(spark, ROWS, "2025-02", tables)
    before = [content(spark.table(t)) for t in tables]
    load_month(spark, ROWS, "2025-02", tables)
    assert [content(spark.table(t)) for t in tables] == before
    assert spark.table("inc_silver").agg({"montant_mad": "sum"}).first()[0] == 27.5


def test_twelve_months_equal_the_full_load(ansi_spark, tables):
    spark = ansi_spark
    for month in MONTHS:
        load_month(spark, ROWS, month, tables)
    valid, rejects = clean(spark, spark.createDataFrame(ROWS, BRONZE))
    assert content(spark.table("inc_silver")) == content(valid)
    assert content(spark.table("inc_rejects")) == content(rejects)


def test_a_corrected_transaction_moves_out_of_the_rejects(ansi_spark, tables):
    spark = ansi_spark
    load_month(spark, [("T1", "CP1", "2025-01-10", "abc", "100")], "2025-01", tables)
    assert (spark.table("inc_silver").count(), spark.table("inc_rejects").count()) == (0, 1)
    load_month(spark, [("T1", "CP1", "2025-01-10", "10", "100")], "2025-01", tables)
    assert (spark.table("inc_silver").count(), spark.table("inc_rejects").count()) == (1, 0)
