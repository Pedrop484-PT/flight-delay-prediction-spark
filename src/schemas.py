"""Schema for the patrickzel BTS flight delay dataset (2019-2023).

The CSV has 32 columns. Declaring them explicitly (instead of inferSchema)
avoids the extra full file scan inferSchema needs, and makes a column type
or rename in the upstream files fail loudly instead of silently shifting data.
"""

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

FLIGHTS_RAW_SCHEMA = StructType([
    StructField("FL_DATE",                  StringType(),  True),
    StructField("AIRLINE",                  StringType(),  True),
    StructField("AIRLINE_DOT",              StringType(),  True),
    StructField("AIRLINE_CODE",             StringType(),  True),
    StructField("DOT_CODE",                 IntegerType(), True),
    StructField("FL_NUMBER",                IntegerType(), True),
    StructField("ORIGIN",                   StringType(),  True),
    StructField("ORIGIN_CITY",              StringType(),  True),
    StructField("DEST",                     StringType(),  True),
    StructField("DEST_CITY",                StringType(),  True),
    StructField("CRS_DEP_TIME",             IntegerType(), True),
    StructField("DEP_TIME",                 DoubleType(),  True),
    StructField("DEP_DELAY",                DoubleType(),  True),
    StructField("TAXI_OUT",                 DoubleType(),  True),
    StructField("WHEELS_OFF",               DoubleType(),  True),
    StructField("WHEELS_ON",                DoubleType(),  True),
    StructField("TAXI_IN",                  DoubleType(),  True),
    StructField("CRS_ARR_TIME",             IntegerType(), True),
    StructField("ARR_TIME",                 DoubleType(),  True),
    StructField("ARR_DELAY",                DoubleType(),  True),
    StructField("CANCELLED",                DoubleType(),  True),
    StructField("CANCELLATION_CODE",        StringType(),  True),
    StructField("DIVERTED",                 DoubleType(),  True),
    StructField("CRS_ELAPSED_TIME",         DoubleType(),  True),
    StructField("ELAPSED_TIME",             DoubleType(),  True),
    StructField("AIR_TIME",                 DoubleType(),  True),
    StructField("DISTANCE",                 DoubleType(),  True),
    StructField("DELAY_DUE_CARRIER",        DoubleType(),  True),
    StructField("DELAY_DUE_WEATHER",        DoubleType(),  True),
    StructField("DELAY_DUE_NAS",            DoubleType(),  True),
    StructField("DELAY_DUE_SECURITY",       DoubleType(),  True),
    StructField("DELAY_DUE_LATE_AIRCRAFT",  DoubleType(),  True),
])

# BTS leaves these null when no delay was attributed to that cause, so null
# really means "0 minutes from this cause". We impute them to 0.0 downstream.
DELAY_CAUSE_COLS = [
    "DELAY_DUE_CARRIER",
    "DELAY_DUE_WEATHER",
    "DELAY_DUE_NAS",
    "DELAY_DUE_SECURITY",
    "DELAY_DUE_LATE_AIRCRAFT",
]

# Maps each source HHMM column to the derived "minutes since midnight" column.
HHMM_TIME_COLS = {
    "CRS_DEP_TIME": "CRS_DEP_MIN",
    "DEP_TIME":     "DEP_MIN",
    "CRS_ARR_TIME": "CRS_ARR_MIN",
    "ARR_TIME":     "ARR_MIN",
    "WHEELS_OFF":   "WHEELS_OFF_MIN",
    "WHEELS_ON":    "WHEELS_ON_MIN",
}

# AIRLINE_DOT holds "<carrier name>: <code>", which duplicates the information
# already split across AIRLINE and AIRLINE_CODE, so we drop it.
DROPPED_COLS = ["AIRLINE_DOT"]
