"""
Algorithm utility functions.
"""

import pandas as pd
import numpy as np
from snowflake.snowpark import functions as sf_F, Window as sp_Window
from snowflake.snowpark import DataFrame as SnowParkDataFrame
from pyspark.sql import functions as py_F, Window as py_Window
from pyspark.sql import DataFrame as SparkDataFrame


def compute_additional_metadata_pd(
    df_orig: pd.DataFrame,
    source_check_columns: list,
    target_check_columns: list,
) -> pd.DataFrame:
    """
    Compute additional metadata columns for the diff DataFrame.

    Parameters:
        zero_threshold_diff_df (pd.DataFrame): DataFrame containing diff results
            where differences exceed zero threshold.

    Returns:
        pd.DataFrame: Updated DataFrame with additional metadata columns.
    """
    block_size = 5
    statuses = np.array(["Known_Error", "No_Error"])
    df_orig["KEDB_STATUS"] = statuses[
        (np.arange(len(df_orig)) // block_size) % 2
    ]
    # Second Comparison status -> "Missing in Aladdin"
    src_cols = [f"{col}_SRC1" for col in source_check_columns]
    trg_cols = [f"{col}_SRC2" for col in target_check_columns]
    # Normalize empty strings to NaN
    df_orig[src_cols + trg_cols] = df_orig[src_cols + trg_cols].replace(
        "", np.nan
    )
    src_missing = df_orig[src_cols].isna().all(axis=1)
    trg_missing = df_orig[trg_cols].isna().all(axis=1)
    df_orig.loc[trg_missing, "COMPARISON_STATUS"] = "Missing in Aladdin"
    df_orig.loc[src_missing, "COMPARISON_STATUS"] = "Missing in Wamco"

    # Third Comparison status -> "Known Error"
    known_error = df_orig["KEDB_STATUS"] == "Known_Error"
    mask = known_error & df_orig["COMPARISON_STATUS"].isna()
    df_orig.loc[mask, "COMPARISON_STATUS"] = "Known Error"

    # 4th Comparison status -> "Unexplained"
    df_orig["COMPARISON_STATUS"] = df_orig["COMPARISON_STATUS"].fillna(
        "Unexplained"
    )

    if "EXPOSURE_SRC1" in df_orig.columns:
        df_orig["EXPOSURE_BUCKET"] = pd.cut(
            df_orig["EXPOSURE_SRC1"],
            bins=[-np.inf, 1_000_000, 5_000_000, np.inf],
            labels=["Low", "Med", "High"],
        )

    return df_orig


def compute_additional_metadata_sp(
    zero_threshold_diff_df: SnowParkDataFrame,
    source_check_columns: list,
    target_check_columns: list,
):
    """
    Snowpark equivalent of compute_additional_metadata_pd.
    Works on zero_threshold_diff_df.
    """

    # ---------------- 1. KEDB_STATUS alternating every 5 rows ----------------
    # Use row_number() to simulate np.arange
    w = sp_Window.orderBy(
        sf_F.lit(1)
    )  # stable ordering (add real key if needed)
    row_num = sf_F.row_number().over(w) - sf_F.lit(1)  # start at 0
    kedb_flag = sf_F.call_function(
        "MOD", sf_F.floor(row_num / 5), sf_F.lit(2)
    )
    zero_threshold_diff_df = zero_threshold_diff_df.withColumn(
        "KEDB_STATUS",
        sf_F.when(kedb_flag == 0, sf_F.lit("Known_Error")).otherwise(
            sf_F.lit("No_Error")
        ),
    )

    # ---------------- 2. COMPARISON_STATUS missing checks ----------------
    src_cols = [f"{col}_SRC1" for col in source_check_columns]
    trg_cols = [f"{col}_SRC2" for col in target_check_columns]

    # All src missing
    src_missing = sf_F.lit(True)
    for c in src_cols:
        src_missing = src_missing & sf_F.col(c).isNull()

    # All trg missing
    trg_missing = sf_F.lit(True)
    for c in trg_cols:
        trg_missing = trg_missing & sf_F.col(c).isNull()

    existing_status = sf_F.col("COMPARISON_STATUS")
    zero_threshold_diff_df = zero_threshold_diff_df.with_column(
        "COMPARISON_STATUS",
        sf_F.when(trg_missing, sf_F.lit("Missing in Aladdin"))
        .when(src_missing, sf_F.lit("Missing in Wamco"))
        .otherwise(existing_status),  # preserve previous status
    )

    # ---------------- 3. Known Error ----------------
    existing_status = sf_F.col("COMPARISON_STATUS")
    zero_threshold_diff_df = zero_threshold_diff_df.with_column(
        "COMPARISON_STATUS",
        sf_F.when(
            (sf_F.col("KEDB_STATUS") == sf_F.lit("Known_Error"))
            & sf_F.col("COMPARISON_STATUS").is_null(),
            sf_F.lit("Known Error"),
        ).otherwise(existing_status),
    )

    # ---------------- 4. Unexplained fallback ----------------
    zero_threshold_diff_df = zero_threshold_diff_df.withColumn(
        "COMPARISON_STATUS",
        sf_F.coalesce(sf_F.col("COMPARISON_STATUS"), sf_F.lit("Unexplained")),
    )

    # ---------------- 5. Exposure Bucket ----------------
    zero_threshold_diff_df = zero_threshold_diff_df.withColumn(
        "EXPOSURE_BUCKET",
        sf_F.when(sf_F.col("EXPOSURE_SRC1") <= 1_000_000, sf_F.lit("Low"))
        .when(sf_F.col("EXPOSURE_SRC1") <= 5_000_000, sf_F.lit("Med"))
        .otherwise(sf_F.lit("High")),
    )

    return zero_threshold_diff_df


def compute_additional_metadata_sprk(
    zero_threshold_diff_df: SparkDataFrame,
    source_check_columns: list,
    target_check_columns: list,
):
    """
    PySpark equivalent of compute_additional_metadata_pd.
    Works on zero_threshold_diff_df.
    """

    # ---------------- 1. KEDB_STATUS alternating every 5 rows ----------------
    w = py_Window.orderBy(
        py_F.lit(1)
    )  # stable ordering (replace with real key if needed)
    row_num = py_F.row_number().over(w) - py_F.lit(1)  # start at 0
    kedb_flag = (row_num / 5).cast("int") % 2  # 0 or 1

    zero_threshold_diff_df = zero_threshold_diff_df.withColumn(
        "KEDB_STATUS",
        py_F.when(kedb_flag == 0, py_F.lit("Known_Error")).otherwise(
            py_F.lit("No_Error")
        ),
    )

    # ---------------- 2. COMPARISON_STATUS missing checks ----------------
    src_cols = [f"{col}_SRC1" for col in source_check_columns]
    trg_cols = [f"{col}_SRC2" for col in target_check_columns]

    # Treat empty string as NULL
    for c in src_cols + trg_cols:
        zero_threshold_diff_df = zero_threshold_diff_df.withColumn(
            c, py_F.nullif(py_F.col(c), py_F.lit(""))
        )

    # All src missing
    src_missing = py_F.lit(True)
    for c in src_cols:
        src_missing = src_missing & py_F.col(c).isNull()

    # All trg missing
    trg_missing = py_F.lit(True)
    for c in trg_cols:
        trg_missing = trg_missing & py_F.col(c).isNull()

    zero_threshold_diff_df = zero_threshold_diff_df.withColumn(
        "COMPARISON_STATUS",
        py_F.when(trg_missing, py_F.lit("Missing in Aladdin"))
        .when(src_missing, py_F.lit("Missing in Wamco"))
        .otherwise(py_F.lit(None)),
    )

    # ---------------- 3. Known Error ----------------
    zero_threshold_diff_df = zero_threshold_diff_df.withColumn(
        "COMPARISON_STATUS",
        py_F.when(
            (py_F.col("KEDB_STATUS") == py_F.lit("Known_Error"))
            & py_F.col("COMPARISON_STATUS").isNull(),
            py_F.lit("Known Error"),
        ).otherwise(py_F.col("COMPARISON_STATUS")),
    )

    # ---------------- 4. Unexplained fallback ----------------
    zero_threshold_diff_df = zero_threshold_diff_df.withColumn(
        "COMPARISON_STATUS",
        py_F.coalesce(py_F.col("COMPARISON_STATUS"), py_F.lit("Unexplained")),
    )

    # ---------------- 5. Exposure Bucket ----------------
    zero_threshold_diff_df = zero_threshold_diff_df.withColumn(
        "EXPOSURE_BUCKET",
        py_F.when(py_F.col("EXPOSURE_SRC1") <= 1_000_000, py_F.lit("Low"))
        .when(py_F.col("EXPOSURE_SRC1") <= 5_000_000, py_F.lit("Med"))
        .otherwise(py_F.lit("High")),
    )

    return zero_threshold_diff_df
