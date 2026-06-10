"""Cleaning transforms for the flight-delay DataFrame.

Each function takes a DataFrame and returns a DataFrame so they chain through
``DataFrame.transform`` and can be unit-tested on small in-memory fixtures
(see ``tests/test_transforms.py``) without touching the raw data.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

from .schemas import DELAY_CAUSE_COLS, DROPPED_COLS, HHMM_TIME_COLS


def parse_dates(df: DataFrame) -> DataFrame:
    """Parse FL_DATE and derive YEAR, MONTH, DAY_OF_MONTH and DAY_OF_WEEK.

    YEAR and MONTH double as the Parquet partition columns in the ETL, which
    is why we materialise them as plain integer columns here. DAY_OF_WEEK uses
    the ISO convention (Mon=1 to Sun=7); F.weekday returns Mon=0, so we add 1.
    """
    return (
        df
        .withColumn("FL_DATE",      F.to_date("FL_DATE", "yyyy-MM-dd"))
        .withColumn("YEAR",         F.year("FL_DATE"))
        .withColumn("MONTH",        F.month("FL_DATE"))
        .withColumn("DAY_OF_MONTH", F.dayofmonth("FL_DATE"))
        .withColumn("DAY_OF_WEEK",  F.weekday("FL_DATE") + 1)
    )


def impute_delay_causes(df: DataFrame) -> DataFrame:
    # A null delay-cause means BTS attributed no minutes to that cause, so 0.0
    # is the correct value, not a missing measurement. Filling it lets these
    # columns be summed or fed to a model without dropping rows.
    return df.fillna({c: 0.0 for c in DELAY_CAUSE_COLS})


def add_target(df: DataFrame, threshold_min: int = 15) -> DataFrame:
    """Add IS_DELAYED using the BTS definition of a delay: ARR_DELAY >= 15 min.

    Cancelled flights never arrived, so they have no arrival delay. We leave
    IS_DELAYED as NULL for them rather than 0, otherwise a model would learn
    to treat cancellations as on-time flights.
    """
    return df.withColumn(
        "IS_DELAYED",
        F.when(F.col("CANCELLED") == 1, F.lit(None))
         .when(F.col("ARR_DELAY") >= threshold_min, 1)
         .otherwise(0)
         .cast(IntegerType()),
    )


def hhmm_to_minutes(df: DataFrame) -> DataFrame:
    """Convert each HHMM clock column into minutes since midnight.

    The raw integers are clock times (1455 means 14:55), so arithmetic on them
    is wrong: 1259 to 1300 looks like a jump of 41 when only one minute passed.
    Splitting into hours (value // 100) and minutes (value % 100) and combining
    as hours*60 + minutes gives a continuous scale that models can use.
    """
    for src, dst in HHMM_TIME_COLS.items():
        c = F.col(src)
        df = df.withColumn(
            dst,
            (c / 100).cast(IntegerType()) * 60 + (c % 100).cast(IntegerType()),
        )
    return df


def drop_redundant(df: DataFrame) -> DataFrame:
    return df.drop(*DROPPED_COLS)


def clean_flights(df: DataFrame) -> DataFrame:
    """Run the full cleaning pipeline in order on the raw flights DataFrame."""
    return (
        df
        .transform(parse_dates)
        .transform(impute_delay_causes)
        .transform(add_target)
        .transform(hhmm_to_minutes)
        .transform(drop_redundant)
    )
