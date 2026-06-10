"""Tests for the cleaning transforms.

Run from the project root:

    pytest tests/

They use a tiny in-memory DataFrame and need no raw data, so a logic or schema
regression is caught here in seconds instead of after a full ETL run on 29M rows.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.transforms import (  # noqa: E402
    add_target,
    clean_flights,
    hhmm_to_minutes,
    impute_delay_causes,
    parse_dates,
)


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    return (
        SparkSession.builder
        .master("local[1]")
        .appName("tests")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )


@pytest.fixture()
def fixture_df(spark):
    """Three rows: one on-time, one delayed, one cancelled."""
    schema = StructType([
        StructField("FL_DATE",                  StringType(),  True),
        StructField("AIRLINE",                  StringType(),  True),
        StructField("AIRLINE_DOT",              StringType(),  True),
        StructField("AIRLINE_CODE",             StringType(),  True),
        StructField("CRS_DEP_TIME",             IntegerType(), True),
        StructField("DEP_TIME",                 DoubleType(),  True),
        StructField("CRS_ARR_TIME",             IntegerType(), True),
        StructField("ARR_TIME",                 DoubleType(),  True),
        StructField("WHEELS_OFF",               DoubleType(),  True),
        StructField("WHEELS_ON",                DoubleType(),  True),
        StructField("ARR_DELAY",                DoubleType(),  True),
        StructField("CANCELLED",                DoubleType(),  True),
        StructField("DELAY_DUE_CARRIER",        DoubleType(),  True),
        StructField("DELAY_DUE_WEATHER",        DoubleType(),  True),
        StructField("DELAY_DUE_NAS",            DoubleType(),  True),
        StructField("DELAY_DUE_SECURITY",       DoubleType(),  True),
        StructField("DELAY_DUE_LATE_AIRCRAFT",  DoubleType(),  True),
    ])
    rows = [
        # 2019-01-07 was a Monday -> DAY_OF_WEEK should be 1
        ("2019-01-07", "United", "United: UA", "UA",
         1455, 1500.0, 1700, 1655.0, 1510.0, 1645.0,
         -5.0, 0.0, None, None, None, None, None),
        ("2020-06-12", "Delta", "Delta: DL", "DL",
         800, 830.0, 1000, 1100.0, 845.0, 1055.0,
         60.0, 0.0, 30.0, None, 30.0, None, None),
        ("2021-03-15", "American", "American: AA", "AA",
         1200, None, 1400, None, None, None,
         None, 1.0, None, None, None, None, None),
    ]
    return spark.createDataFrame(rows, schema)


def test_parse_dates_derives_correct_iso_weekday(fixture_df):
    out = parse_dates(fixture_df).select("FL_DATE", "YEAR", "MONTH", "DAY_OF_WEEK").collect()
    by_year = {r["YEAR"]: r for r in out}
    assert by_year[2019]["DAY_OF_WEEK"] == 1   # 2019-01-07 was a Monday
    assert by_year[2020]["DAY_OF_WEEK"] == 5   # 2020-06-12 was a Friday
    assert by_year[2021]["DAY_OF_WEEK"] == 1   # 2021-03-15 was a Monday
    assert by_year[2020]["MONTH"] == 6


def test_impute_delay_causes_replaces_null_with_zero(fixture_df):
    out = impute_delay_causes(fixture_df).select(
        "DELAY_DUE_CARRIER", "DELAY_DUE_WEATHER", "DELAY_DUE_NAS",
        "DELAY_DUE_SECURITY", "DELAY_DUE_LATE_AIRCRAFT",
    ).collect()
    values = [v for row in out for v in row.asDict().values()]
    # Imputation fills NULLs with 0.0 but must preserve existing attributed delays.
    assert None not in values                 # every null became 0.0
    assert values.count(30.0) == 2            # the two real 30.0 minutes survive
    assert values.count(0.0) == len(values) - 2


def test_add_target_null_for_cancelled_and_correct_threshold(fixture_df):
    out = add_target(fixture_df).select("ARR_DELAY", "CANCELLED", "IS_DELAYED").collect()
    on_time, delayed, cancelled = out
    assert on_time["IS_DELAYED"] == 0
    assert delayed["IS_DELAYED"] == 1
    assert cancelled["IS_DELAYED"] is None


def test_add_target_threshold_boundary(spark):
    schema = StructType([
        StructField("ARR_DELAY", DoubleType(), True),
        StructField("CANCELLED", DoubleType(), True),
    ])
    df = spark.createDataFrame(
        [(14.99, 0.0), (15.0, 0.0), (15.01, 0.0)], schema
    )
    out = [r["IS_DELAYED"] for r in add_target(df).collect()]
    assert out == [0, 1, 1]


def test_hhmm_to_minutes_arithmetic(fixture_df):
    out = hhmm_to_minutes(fixture_df).select("CRS_DEP_TIME", "CRS_DEP_MIN").collect()
    # 1455 -> 14*60 + 55 = 895; 800 -> 480; 1200 -> 720
    assert {r["CRS_DEP_TIME"]: r["CRS_DEP_MIN"] for r in out} == {
        1455: 895, 800: 480, 1200: 720,
    }


def test_clean_flights_full_pipeline(fixture_df):
    out = clean_flights(fixture_df)
    cols = set(out.columns)
    # Derived columns landed
    assert {"YEAR", "MONTH", "DAY_OF_MONTH", "DAY_OF_WEEK",
            "IS_DELAYED", "CRS_DEP_MIN", "DEP_MIN", "ARR_MIN"} <= cols
    # Redundant column dropped
    assert "AIRLINE_DOT" not in cols
    # Row count preserved
    assert out.count() == fixture_df.count()
