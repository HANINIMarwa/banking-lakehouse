from datetime import date

from src.silver_cleaning import parsed_date, parsed_double


def parse(spark, values, parser):
    df = spark.createDataFrame([(i, v) for i, v in enumerate(values)], "id INT, raw STRING")
    rows = df.select("id", parser("raw").alias("parsed")).orderBy("id").collect()
    return [r.parsed for r in rows]


def test_both_date_formats_are_parsed(spark):
    assert parse(spark, ["2025-02-28", "28/02/2025", "2024-02-29"], parsed_date) == [
        date(2025, 2, 28), date(2025, 2, 28), date(2024, 2, 29)]


def test_day_comes_before_month_with_slashes(spark):
    assert parse(spark, ["03/04/2025"], parsed_date) == [date(2025, 4, 3)]


def test_invalid_dates_become_null(spark):
    values = ["2025-02-30", "31/04/2025", "2025-13-01", "2025", "2025-1-5", "hier", "", None]
    assert parse(spark, values, parsed_date) == [None] * len(values)


def test_numbers_are_parsed(spark):
    assert parse(spark, ["10.5", "0", "-3"], parsed_double) == [10.5, 0.0, -3.0]


def test_invalid_numbers_become_null(spark):
    values = ["abc", "12,5", "NaN", "Infinity", "-Infinity", "", None]
    assert parse(spark, values, parsed_double) == [None] * len(values)
