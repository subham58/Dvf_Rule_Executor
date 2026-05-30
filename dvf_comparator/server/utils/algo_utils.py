"""
Algo utils
"""
import os
import shutil
import difflib
from typing import List, Union
import pandas as pd
from pyspark.sql import DataFrame as SparkDataFrame
from snowflake.snowpark import DataFrame as SnowparkDataFrame
from snowflake.snowpark.types import (
    FloatType,
    DoubleType,
    DecimalType,
    IntegerType,
    LongType,
    DateType,
    TimestampType,
)
from snowflake.snowpark.functions import col, count as sf_count
from dvf_comparator.server.exceptions.dvf_exceptions import ConsistencyError
from dvf_comparator.server.internals.logger import log as logger

DataFrameType = Union[pd.DataFrame, SparkDataFrame, SnowparkDataFrame]


def is_numeric(dtype):
    """
    Check is numeric
    """
    return isinstance(
        dtype, (FloatType, DoubleType, DecimalType, LongType, IntegerType)
    )


def is_date(dtype):
    """
    Check if datetype
    """
    return isinstance(dtype, (DateType, TimestampType))


def suggest_closest(col, available_cols):
    """
    Utility to suggest closest match
    """
    match = difflib.get_close_matches(col, available_cols, n=1)
    return (
        f" Did you mean '{match[0]}'?" if match else "(No close match found)"
    )


def validate_columns_in_df(
    df1: DataFrameType,
    df2: DataFrameType,
    source_columns: list,
    target_columns: list,
    source_key_columns: list,
    target_key_columns: list,
):
    """
    Validates:
      1. Missing columns in both dataframes
      2. NULLs in key columns
      3. Duplicate values in key columns

    Works with Pandas, PySpark, and Snowpark.
    """
    # 1. Validate column existence
    missing_columns_in_source_df = [
        col for col in source_columns if col not in df1.columns
    ]
    missing_columns_in_target_df = [
        col for col in target_columns if col not in df2.columns
    ]

    missing_cols_with_suggestion_df1 = []
    missing_cols_with_suggestion_df2 = []
    for col in missing_columns_in_source_df:
        suggestion = suggest_closest(col, df1.columns)
        missing_cols_with_suggestion_df1.append(f"{col}{suggestion}")

    for col in missing_columns_in_target_df:
        suggestion = suggest_closest(col, df1.columns)
        missing_cols_with_suggestion_df2.append(f"{col}{suggestion}")

    if missing_cols_with_suggestion_df1:
        raise ConsistencyError(
            f"Consistency Error: Columns missing in df1 → {missing_cols_with_suggestion_df1}"
        )

    if missing_cols_with_suggestion_df2:
        raise ConsistencyError(
            f"Consistency Error: Columns missing in df2 → {missing_cols_with_suggestion_df2}"
        )

    # 2. Validate Key Columns for NULLs and Duplicates
    _validate_key_column(df1, source_key_columns, "df1")
    _validate_key_column(df2, target_key_columns, "df2")

    return True


def _validate_key_column(df: DataFrameType, key_columns: list, df_name: str):
    """
    Helper: Checks NULLs & duplicates in key columns for Pandas/Spark/Snowpark.
    """

    # No key column? Skip
    if not key_columns:
        return

    # Detect engine
    is_pandas = isinstance(df, pd.DataFrame)
    is_spark = SparkDataFrame is not None and isinstance(df, SparkDataFrame)
    is_snowpark = SnowparkDataFrame is not None and isinstance(
        df, SnowparkDataFrame
    )

    for key_col in key_columns:
        # Check NULL values
        if is_pandas:
            null_count = df[key_col].isnull().sum()
        elif is_spark:
            null_count = df.filter(df[key_col].isNull()).count()
        elif is_snowpark:
            null_count = df.filter(df[key_col].is_null()).count()
        else:
            raise TypeError(
                f"Unsupported dataframe type for {df_name}: {type(df)}"
            )

        if null_count > 0:
            raise AssertionError(
                f" Key column `{key_col}` in {df_name} contains {null_count} NULL values."
            )

        # Check Duplicates
        if is_pandas:
            duplicate_count = df.duplicated(subset=[key_col]).sum()
        elif is_spark:
            duplicate_count = (
                df.groupBy(key_col).count().filter("count > 1").count()
            )
        elif is_snowpark:
            duplicate_count = (
                df.group_by(col(key_col))
                .agg(sf_count("*").alias("cnt"))
                .filter(col("cnt") > 1)
                .count()
            )
        else:
            duplicate_count = 0

        if duplicate_count > 0:
            raise AssertionError(
                f"Key column `{key_col}` in {df_name} contains {duplicate_count} duplicate values."
            )


def write_large_df_efficiently(df, output_path, num_partitions=20):
    """
    Write large data into parquet
    """
    df = df.repartition(num_partitions)
    df.write.mode("overwrite").option("compression", "snappy").parquet(
        output_path
    )


def str_to_upper_case_list(column_str: str) -> List[str]:
    """
    Converts a comma-separated string into a list of uppercase, stripped column names.
    """
    if not column_str or not isinstance(column_str, str):
        return []
    return [col.strip().upper() for col in column_str.split(",")]


def delete_temp_dir(output_dir: str):
    """
    Deletes the temporary directory created for the report.
    """
    temp_dir = os.path.join(output_dir, "tmp")
    if os.path.exists(temp_dir):
        shutil.rmtree(temp_dir)
        logger.info("Temporary directory deleted successfully.")
    else:
        logger.warning("Temporary directory does not exist.")
