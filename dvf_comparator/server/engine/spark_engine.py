"""
Spark Engine executor
"""

import os
import time
from functools import reduce
from typing import List, Dict, Optional
from pyspark.sql.functions import col as py_col
from pyspark.sql import functions as py_F
from pyspark.sql.functions import isnan
from pyspark.sql.types import (
    FloatType as py_FloatType,
    DoubleType as py_DoubleType,
    DecimalType as py_DecimalType,
    IntegerType as py_IntegerType,
    LongType as py_LongType,
    StringType as py_StringType,
    TimestampType as py_TimestampType,
)
from pyspark.sql import DataFrame as SparkDataFrame
from dvf_comparator.server.internals.logger import log as logger
from dvf_comparator.algo_summary_report.log_stage import log_and_record_stage
from dvf_comparator.server.utils.algo_utils import write_large_df_efficiently
from dvf_comparator.server.utils.colmapping_utils import build_canonical_map
from dvf_comparator.server.code.database_ops.insert_relation import (
    save_diff_data_to_db,
)
from dvf_comparator.engine_utils.algorithm_utils import (
    compute_additional_metadata_sprk,
)


def add_canonical_column(col_name, mapping_expr, cast_to_str=False):
    """Add a canonical column using a mapping dictionary (PySpark)."""
    col_expr = py_F.col(col_name)
    if cast_to_str:
        col_expr = col_expr.cast(py_StringType())
    if mapping_expr is None:
        return col_expr
    mapped_val = mapping_expr.getItem(col_expr)
    return py_F.coalesce(mapped_val, col_expr)


def get_py_intersection_df(
    df1,
    df2,
    source_key_columns,
    source_check_columns,
    target_key_columns,
    target_check_columns,
    source_additional_columns,
    target_additional_columns,
):
    """
    pyspark intersection df
    """
    for old_key in target_key_columns:
        df2 = df2.withColumnRenamed(old_key, f"{old_key}_src2")

    # Rename source_check_columns in df1
    for col_name in source_check_columns + source_additional_columns:
        df1 = df1.withColumnRenamed(col_name, f"{col_name}_SRC1")

    # Rename non-key check columns in df2
    for col_name in target_check_columns + target_additional_columns:
        if col_name not in target_key_columns:
            df2 = df2.withColumnRenamed(col_name, f"{col_name}_SRC2")

    # Build join condition
    conditions = [
        py_col(f1_key) == py_col(f"{f2_key}_SRC2")
        for f1_key, f2_key in zip(source_key_columns, target_key_columns)
    ]

    if not conditions:
        raise ValueError(
            "No join conditions were generated. Check key column lists."
        )

    join_condition = reduce(lambda x, y: x & y, conditions)
    # Perform the join
    intersection_df = df1.join(df2, on=join_condition, how="inner")

    # Select output columns: keys + interleaved check columns
    interleaved_cols = []
    for src_col, trg_col in zip(source_check_columns, target_check_columns):
        interleaved_cols.append(f"{src_col}_SRC1")
        interleaved_cols.append(f"{trg_col}_SRC2")
    for src_col, trg_col in zip(
        source_additional_columns, target_additional_columns
    ):
        interleaved_cols.append(f"{src_col}_SRC1")
        interleaved_cols.append(f"{trg_col}_SRC2")

    result_df = intersection_df.select(*source_key_columns, *interleaved_cols)
    return result_df, join_condition, df1, df2


def pyspark_difference_count(
    pyspark_df: SparkDataFrame,
    source_check_columns: List[str],
    threshold: float,
    target_check_columns: List[str],
    column_thresholds: Optional[Dict[str, float]],
    rule_name: str,
    rule_config_name: str,
    global_run_id: str,
    rule_run_id: str,
    dvf_snf_creds: dict[str, str],
    col_mappings: Optional[list[list[list[str]]]] = None,
    value_equivalence_mappings: Optional[dict[str, str]] = None,
    compute_sec_reports: Optional[bool] = False,
):
    """
    Calculate pyspark difference count
    """
    # Convert column_thresholds keys to uppercase for consistency
    dataframe_count = pyspark_df.count()
    column_thresholds = {
        key.upper(): value for key, value in (column_thresholds or {}).items()
    }

    numeric_types = (
        py_FloatType,
        py_DoubleType,
        py_DecimalType,
        py_LongType,
        py_IntegerType,
    )

    threshold_breach_counts = 0
    conditions = []
    exact_match_conditions = []

    mapped_pairs = (
        {(src.lower(), trg.lower()) for (src, trg), _ in col_mappings}
        if col_mappings
        else {}
    )

    # Build a dict of column names to data types
    schema_dict = {
        field.name: field.dataType for field in pyspark_df.schema.fields
    }

    if col_mappings:
        canonical_map = build_canonical_map(
            col_mappings, value_equivalence_mappings
        )
        str_mappings = {str(k): str(v) for k, v in canonical_map.items()}
        mapping_expr = py_F.create_map(
            [
                x
                for kv in str_mappings.items()
                for x in (py_F.lit(str(kv[0])), py_F.lit(str(kv[1])))
            ]
        )

        for src_col, trg_col in zip(
            source_check_columns, target_check_columns
        ):
            src_name = f"{src_col}_SRC1"
            trg_name = f"{trg_col}_SRC2"
            col_pair_key = (src_name.lower(), trg_name.lower())

            if col_pair_key not in mapped_pairs:
                # No canonicalization → skip
                continue

            # Pick correct mapping set based on dtype
            src_dtype = schema_dict.get(src_name.upper())
            trg_dtype = schema_dict.get(trg_name.upper())

            src_expr = add_canonical_column(
                src_name,
                mapping_expr,
                cast_to_str=not isinstance(src_dtype, py_StringType),
            )
            trg_expr = add_canonical_column(
                trg_name,
                mapping_expr,
                cast_to_str=not isinstance(trg_dtype, py_StringType),
            )

            spark_df = spark_df.withColumn(f"{src_name}_CANON", src_expr)
            spark_df = spark_df.withColumn(f"{trg_name}_CANON", trg_expr)

    schema = {field.name: field.dataType for field in pyspark_df.schema.fields}

    for src_col, trg_col in zip(source_check_columns, target_check_columns):
        src_name = f"{src_col}_SRC1"
        trg_name = f"{trg_col}_SRC2"
        col_pair_key = (src_col.lower(), trg_col.lower())
        src = (
            f"{src_col}_SRC1_CANON"
            if col_pair_key in mapped_pairs
            else src_name
        )
        trg = (
            f"{trg_col}_SRC2_CANON"
            if col_pair_key in mapped_pairs
            else trg_name
        )
        src_dtype = schema[src]
        trg_dtype = schema[trg]
        base_col = (
            src_col.upper()
            if src_col == trg_col
            else f"{src_col}_{trg_col}".lower()
        )
        column_threshold = column_thresholds.get(base_col.upper(), threshold)

        if isinstance(src_dtype, numeric_types) and isinstance(
            trg_dtype, numeric_types
        ):
            src_is_null = py_col(src).isNull() | isnan(py_col(src))
            trg_is_null = py_col(trg).isNull() | isnan(py_col(trg))
            both_null = src_is_null & trg_is_null
            exact_match = both_null | (py_col(src) == py_col(trg))

            src_val = py_F.when(src_is_null, py_F.lit(0)).otherwise(
                py_col(src)
            )
            trg_val = py_F.when(trg_is_null, py_F.lit(0)).otherwise(
                py_col(trg)
            )
            # Use Decimal(str(val)) to avoid float precision issues like 3.0200000000000005
            # Ensures consistent comparison against threshold
            threshold_check = (
                py_F.round(py_F.abs(src_val - trg_val), 10) <= column_threshold
            )

            condition = threshold_check
            exact_match_condition = exact_match
        elif isinstance(src_dtype, py_TimestampType) or isinstance(
            trg_dtype,
            py_TimestampType
            or src_name.upper().endswith("_DATE")
            or trg_name.upper().endswith("_DATE"),
        ):
            src_val = py_col(src_name).cast("timestamp")
            trg_val = py_col(trg_name).cast("timestamp")

            both_null = src_val.isNull() & trg_val.isNull()
            exact_match = both_null | (src_val == trg_val)
            diff = py_F.abs(py_F.datediff(src_val, trg_val))
            threshold_check = diff <= column_threshold
            condition = threshold_check
            exact_match_condition = exact_match
        else:
            both_null = py_col(src).isNull() & py_col(trg).isNull()
            equal_non_null = (
                py_col(src).isNotNull()
                & py_col(trg).isNotNull()
                & (py_col(src) == py_col(trg))
            )
            exact_match = both_null | equal_non_null
            condition = exact_match
            exact_match_condition = exact_match

        conditions.append(condition)
        exact_match_conditions.append(exact_match_condition)

    # Filter rows where at least one column doesn't match
    filtered_merged_matched_df = pyspark_df.filter(
        reduce(lambda x, y: x & y, exact_match_conditions)
    )
    zero_threshold_diff_df = pyspark_df.filter(
        ~reduce(lambda x, y: x & y, exact_match_conditions)
    )

    # Add flag columns
    flag_columns = []
    for src_col, trg_col in zip(source_check_columns, target_check_columns):
        src_name = f"{src_col}_SRC1"
        trg_name = f"{trg_col}_SRC2"
        col_pair_key = (src_name.lower(), trg_name.lower())
        src = (
            f"{src_col}_SRC1_CANON"
            if col_pair_key in mapped_pairs
            else src_name
        )
        trg = (
            f"{trg_col}_SRC2_CANON"
            if col_pair_key in mapped_pairs
            else trg_name
        )
        src_dtype = schema[src]
        trg_dtype = schema[trg]
        flag_col = (
            f"_SYSFLAG_{src_col}_SRC1_{trg_col}_SRC2"
            if src_col != trg_col
            else f"_SYSFLAG_{src_col}"
        )
        variance_col = (
            f"VARIANCE_{src_col}_SRC1_{trg_col}_SRC2"
            if src_col != trg_col
            else f"VARIANCE_{src_col}"
        )
        base_column_name = (
            src_col.upper()
            if src_col == trg_col
            else f"{src_col}_{trg_col}".lower()
        )
        column_threshold = column_thresholds.get(
            base_column_name.upper(), threshold
        )

        if isinstance(src_dtype, numeric_types) and isinstance(
            trg_dtype, numeric_types
        ):
            src_is_null = py_col(src).isNull() | isnan(py_col(src))
            trg_is_null = py_col(trg).isNull() | isnan(py_col(trg))
            both_null = src_is_null & trg_is_null

            src_val = py_F.when(src_is_null, py_F.lit(0)).otherwise(
                py_col(src)
            )
            trg_val = py_F.when(trg_is_null, py_F.lit(0)).otherwise(
                py_col(trg)
            )

            diff = py_F.round(py_F.abs(src_val - trg_val), 10)
            diff_exceeds_threshold = diff > column_threshold

            flag = (
                py_F.when(both_null, py_F.lit(0))
                .when(diff_exceeds_threshold, py_F.lit(1))
                .otherwise(py_F.lit(0))
            )
            zero_threshold_diff_df = zero_threshold_diff_df.withColumn(
                variance_col, diff
            )
            filtered_merged_matched_df = filtered_merged_matched_df.withColumn(
                variance_col, diff
            )
            filtered_merged_unmatched_df = (
                filtered_merged_unmatched_df.withColumn(variance_col, diff)
            )
        elif isinstance(src_dtype, py_TimestampType) or isinstance(
            trg_dtype,
            py_TimestampType
            or src_name.upper().endswith("_DATE")
            or trg_name.upper().endswith("_DATE"),
        ):
            src_val = py_col(src_name).cast("timestamp")
            trg_val = py_col(trg_name).cast("timestamp")

            both_null = src_val.isNull() & trg_val.isNull()
            exact_match = both_null | (src_val == trg_val)
            diff = py_F.abs(py_F.datediff(src_val, trg_val))
            threshold_check = diff > column_threshold
            flag = (
                py_F.when(both_null, py_F.lit(0))
                .when(diff_exceeds_threshold, py_F.lit(1))
                .otherwise(py_F.lit(0))
            )
            condition = threshold_check
            exact_match_condition = exact_match
            zero_threshold_diff_df = zero_threshold_diff_df.withColumn(
                variance_col, py_F.lit("NA")
            )
            filtered_merged_matched_df = filtered_merged_matched_df.withColumn(
                variance_col, py_F.lit("NA")
            )
        else:
            both_null = py_col(src).isNull() & py_col(trg).isNull()
            equal_non_null = (
                py_col(src).isNotNull()
                & py_col(trg).isNotNull()
                & (py_col(src) == py_col(trg))
            )
            flag = py_F.when(
                both_null | equal_non_null, py_F.lit(0)
            ).otherwise(py_F.lit(1))
            zero_threshold_diff_df = zero_threshold_diff_df.withColumn(
                variance_col, py_F.lit("NA")
            )
            filtered_merged_matched_df = filtered_merged_matched_df.withColumn(
                variance_col, py_F.lit("NA")
            )
            filtered_merged_unmatched_df = (
                filtered_merged_unmatched_df.withColumn(
                    variance_col, py_F.lit("NA")
                )
            )
        filtered_merged_matched_df = filtered_merged_matched_df.withColumn(
            flag_col, flag
        )
        zero_threshold_diff_df = zero_threshold_diff_df.withColumn(
            flag_col, flag
        )
        flag_columns.append(flag_col)

    canon_cols = [c for c in pyspark_df.columns if c.endswith("_CANON")]
    if canon_cols:
        filtered_merged_unmatched_df = filtered_merged_unmatched_df.drop(
            *canon_cols
        )
        filtered_merged_matched_df = filtered_merged_matched_df.drop(
            *canon_cols
        )
        zero_threshold_diff_df = zero_threshold_diff_df.drop(*canon_cols)

    logger.info("Compute Comparison status/Exposure Bucket/KEDB Status")
    zero_threshold_diff_df = zero_threshold_diff_df.withColumn(
        "MISMATCH_COUNT", sum(py_F.col(col) for col in flag_columns)
    )

    filtered_merged_matched_df = filtered_merged_matched_df.withColumn(
        "MISMATCH_COUNT", sum(py_col.col(col) for col in flag_columns)
    )

    # Add COMPARISON_STATUS = "Clean" when mismatch count == 0
    zero_threshold_diff_df = zero_threshold_diff_df.withColumn(
        "COMPARISON_STATUS",
        py_F.when(py_F.col("MISMATCH_COUNT") == 0, py_F.lit("Clean")),
    )

    # Apply additional metadata function
    zero_threshold_diff_df = compute_additional_metadata_sprk(
        zero_threshold_diff_df=zero_threshold_diff_df,
        source_check_columns=source_check_columns,
        target_check_columns=target_check_columns,
    )

    # For matched df always Clean
    filtered_merged_matched_df = filtered_merged_matched_df.withColumn(
        "COMPARISON_STATUS", py_F.lit("Clean")
    )

    logger.info("Save Diff result in DB")
    save_diff_data_to_db(
        diff_data_df=zero_threshold_diff_df,
        matched_data_df=filtered_merged_matched_df,
        rule_name=rule_name,
        rule_config_name=rule_config_name,
        global_run_id=global_run_id,
        rule_run_id=rule_run_id,
        dvf_snf_creds=dvf_snf_creds,
    )

    if compute_sec_reports:
        # Union matched + zero_threshold_diff_df
        filtered_merged_unmatched_df = filtered_merged_matched_df.unionByName(
            zero_threshold_diff_df, allowMissingColumns=True
        )
    else:
        # Only rows where MISMATCH_COUNT > 0
        filtered_merged_unmatched_df = zero_threshold_diff_df.filter(
            py_F.col("MISMATCH_COUNT") > 0
        )

    result_diff_columns = filtered_merged_unmatched_df.columns
    exact_match_count = filtered_merged_matched_df.count()
    threshold_breach_counts = filtered_merged_unmatched_df.count()
    row_differences_count = dataframe_count - exact_match_count

    return (
        exact_match_count,
        row_differences_count,
        result_diff_columns,
        filtered_merged_unmatched_df,
        threshold_breach_counts,
    )


def get_pyspark_only_source_count(
    df1,
    df2,
    join_condition,
    diff_data_df,
    uid: str = None,
    output_dir: str = None,
):
    """
    Get pyspark source count
    """

    # Only in source1
    t0 = time.time()
    only_src1_df = df1.join(df2, join_condition, "left_anti")
    logger.info(
        "----- Only-source1 join completed in %ss.", round(time.time() - t0, 2)
    )
    log_and_record_stage(
        "Only-source1 join completed in",
        round(time.time() - t0, 2),
        "spark",
        "spark",
    )
    t1 = time.time()
    if only_src1_df.rdd.isEmpty():
        logger.info("Only source 1 dataframe is empty.")
        only_src1_df_count = 0
    else:
        only_src1_df_count = only_src1_df.count()

    logger.info(
        "Only-source1 count completed in %ss.",
        round(time.time() - t1, 2),
    )
    log_and_record_stage(
        "Only-source1 count completed in",
        round(time.time() - t1, 2),
        "spark",
        "spark",
    )
    only_src1_path = os.path.join(f"{output_dir}/tmp/{uid}", "only_src1")

    t2 = time.time()
    write_large_df_efficiently(only_src1_df, only_src1_path)
    logger.info(
        "Only-source1 write to parquet completed in %ss.",
        round(time.time() - t2, 2),
    )
    log_and_record_stage(
        "Only-source1 write to parquet completed in",
        round(time.time() - t2, 2),
        "spark",
        "spark",
    )

    # Only in source2
    t3 = time.time()
    only_src2_df = df2.join(df1, join_condition, "left_anti")
    logger.info(
        "Only-source2 join completed in %ss.", round(time.time() - t3, 2)
    )
    log_and_record_stage(
        "Only-source2 join completed in",
        round(time.time() - t3, 2),
        "spark",
        "spark",
    )

    t4 = time.time()
    if only_src2_df.rdd.isEmpty():
        only_src2_df_count = 0
    else:
        only_src2_df_count = only_src2_df.count()
    logger.info(
        "Only-source2 count completed in %ss.",
        round(time.time() - t4, 2),
    )
    log_and_record_stage(
        "Only-source2 count completed in",
        round(time.time() - t4, 2),
        "spark",
        "spark",
    )
    only_src2_path = os.path.join(f"{output_dir}/tmp/{uid}", "only_src2")
    t5 = time.time()
    write_large_df_efficiently(only_src2_df, only_src2_path)
    logger.info(
        "Only-source2 data written in %ss.", round(time.time() - t5, 2)
    )
    log_and_record_stage(
        "Only-source2 data written in",
        round(time.time() - t5, 2),
        "spark",
        "spark",
    )

    # Diff result data
    t6 = time.time()
    logger.info("Diff count completed in %ss.", round(time.time() - t6, 2))
    log_and_record_stage(
        "Diff count completed in",
        round(time.time() - t6, 2),
        "spark",
        "spark",
    )
    diff_result_path = os.path.join(f"{output_dir}/tmp/{uid}", "diff_result")
    t7 = time.time()
    write_large_df_efficiently(diff_data_df, diff_result_path)
    logger.info("Diff data written in %ss.", round(time.time() - t7, 2))
    log_and_record_stage(
        "Diff data written in",
        round(time.time() - t7, 2),
        "spark",
        "spark",
    )
    return (
        diff_result_path,
        only_src1_path,
        only_src2_path,
        only_src1_df_count,
        only_src2_df_count,
    )
