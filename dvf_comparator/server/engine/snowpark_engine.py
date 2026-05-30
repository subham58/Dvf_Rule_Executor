"""
Snowpark Engine executor
"""

import os
from functools import reduce
from operator import and_
import time
from typing import List, Dict, Optional
from snowflake.snowpark.functions import col
from snowflake.snowpark import DataFrame as SnowparkDataFrame
import snowflake.snowpark.functions as F
from snowflake.snowpark.types import StringType
from dvf_comparator.server.utils.algo_utils import is_numeric, is_date
from dvf_comparator.server.internals.logger import log as logger
from dvf_comparator.algo_summary_report.log_stage import log_and_record_stage
from dvf_comparator.server.code.database_ops.insert_relation import (
    save_diff_data_to_db,
)
from dvf_comparator.engine_utils.algorithm_utils import (
    compute_additional_metadata_sp,
)


def add_canonical_column(col_name, mapping, cast_to_str=False):
    """Add a canonical column using a mapping dictionary."""
    expr = F.col(col_name)
    if cast_to_str:
        expr = expr.cast(StringType())
    for val, canon_val in mapping.items():
        expr = F.when(
            F.col(col_name).cast(StringType()) == F.lit(str(val)),
            F.lit(str(canon_val)),
        ).otherwise(expr)
    return expr


def get_intersection_df(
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
    Gen intersection dataframe
    """
    # Rename join key columns in df2 to avoid ambiguity during join
    for old_key, new_key in zip(
        target_key_columns, [f"{k}_src2" for k in target_key_columns]
    ):
        df2 = df2.with_column_renamed(old_key, new_key)

    # Rename specified columns in df1 with suffix "_src1"
    for col_name in source_check_columns + source_additional_columns:
        df1 = df1.with_column_renamed(col_name, f"{col_name}_SRC1")

    # Rename non-key check columns in df2 with suffix '_src2' (excluding already renamed keys)
    for col_name in target_check_columns + target_additional_columns:
        if col_name not in target_key_columns:
            df2 = df2.with_column_renamed(col_name, f"{col_name}_SRC2")

    # Join DataFrames on key columns
    conditions = [
        col(df1_key) == col(f"{df2_key}_src2")
        for df1_key, df2_key in zip(source_key_columns, target_key_columns)
    ]

    join_condition = reduce(and_, conditions)

    # Perform the intersection join
    intersection_df = df1.join(df2, join_condition, join_type="inner")

    # Select only required columns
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


def difference_count(
    snowpark_df: SnowparkDataFrame,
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
    Calculate difference count between SRC1 and SRC2 columns.
    """
    dataframe_count = snowpark_df.count()
    if column_thresholds is not None:
        column_thresholds = {
            key.upper(): value for key, value in column_thresholds.items()
        }
    else:
        column_thresholds = {}

    exact_match_conditions = []
    threshold_breach_counts = 0
    row_differences_count = 0
    exact_match_count = 0

    # Step 1: Normalize mappings into Python dict
    mappings = {}
    if col_mappings:
        for col_map in col_mappings:
            cols = col_map["columns"]
            mids = col_map["mapping_ids"]

            for mid in mids:
                row = next(
                    (
                        r
                        for r in value_equivalence_mappings
                        if r["MAPPING_ID"] == mid
                    ),
                    None,
                )
                if not row:
                    continue

                mapping_dict = {}

                if all(isinstance(c, list) for c in cols):  # multi-col mapping
                    src_vals = row["SRC1_VALUE"].split(",")
                    trg_vals = row["SRC2_VALUE"].split(",")
                    for col_pair, s_val, t_val in zip(
                        cols, src_vals, trg_vals
                    ):
                        src_col, trg_col = col_pair
                        mapping_dict[(src_col.upper(), trg_col.upper())] = (
                            s_val,
                            t_val,
                        )
                else:  # 1v1 mapping
                    src_val = row["SRC1_VALUE"]
                    trg_val = row["SRC2_VALUE"]
                    mapping_dict[(cols[0].upper(), cols[1].upper())] = (
                        src_val,
                        trg_val,
                    )
                mappings[mid] = mapping_dict

        # Step 3: Sort mappings by number of column-pairs (desc) for precedence
        sorted_mids = sorted(
            mappings.keys(), key=lambda x: len(mappings[x]), reverse=True
        )
        final_mappings = {}
        covered_pairs = set()  # stores ((src, trg), (s_val, t_val))
        for mid in sorted_mids:
            mapping = mappings[mid]
            pairs = {
                ((src, trg), (s_val, t_val))
                for (src, trg), (s_val, t_val) in mapping.items()
            }

            # only include if not fully covered
            if not pairs.issubset(covered_pairs):
                final_mappings[mid] = mapping
                covered_pairs |= pairs

        sorted_mids = list(final_mappings.keys())
        mappings = final_mappings

        # Step 4: Apply mappings in precedence order
        consumed_mask = {col: F.lit(False) for col in snowpark_df.columns}

        # Step 5: For each mapping, build mask and apply all-or-nothing variance
        for mid in sorted_mids:
            mapping = mappings[mid]
            mask = F.lit(True)
            for (src_col, trg_col), (s_val, t_val) in mapping.items():
                mask = mask & (snowpark_df[src_col] == F.lit(s_val)) & (snowpark_df[trg_col] == F.lit(t_val))
                mask = mask & (~consumed_mask[src_col]) & (~consumed_mask[trg_col])

            for src_col, trg_col in mapping.keys():
                # Determine base name for variance column
                src_base = (
                    src_col[:-5] if src_col.endswith("_SRC1") else src_col
                )
                trg_base = (
                    trg_col[:-5] if trg_col.endswith("_SRC2") else trg_col
                )
                variance_col = (
                    f"VARIANCE_{src_col}_{trg_col}".upper()
                    if src_base != trg_base
                    else f"VARIANCE_{src_base}".upper()
                )

                # Assign "NO" where mask is True, else preserve existing value
                if variance_col in snowpark_df.columns:
                    snowpark_df = snowpark_df.with_column(
                        variance_col,
                        F.when(mask, F.lit("NO")).otherwise(F.col(variance_col))
                    )
                else:
                    snowpark_df = snowpark_df.with_column(
                        variance_col,
                        F.when(mask, F.lit("NO"))
                    )
                consumed_mask[src_col] = F.when(mask, F.lit(True)).otherwise(
                    consumed_mask[src_col]
                )
                consumed_mask[trg_col] = F.when(mask, F.lit(True)).otherwise(
                    consumed_mask[trg_col]
                )

    schema = {
        field.name: field.datatype for field in snowpark_df.schema.fields
    }
    flag_columns = []

    for source_1_column, source_2_column in zip(
        source_check_columns, target_check_columns
    ):
        src = f"{source_1_column}_SRC1"
        trg = f"{source_2_column}_SRC2"
        src_dtype = schema[src]
        trg_dtype = schema[trg]
        base_column_name = source_1_column.upper()
        column_threshold = column_thresholds.get(base_column_name, threshold)

        flag_col = (
            f"_SYSFLAG_{source_1_column}_SRC1_{source_2_column}_SRC2"
            if source_1_column != source_2_column
            else f"_SYSFLAG_{source_1_column}"
        )
        variance_col = (
            f"VARIANCE_{source_1_column}_SRC1_{source_2_column}_SRC2"
            if source_1_column != source_2_column
            else f"VARIANCE_{source_1_column}"
        )
        if is_numeric(src_dtype) and is_numeric(trg_dtype):
            both_null = F.col(src).isNull() & F.col(trg).isNull()
            exact_match = both_null | (F.col(src) == F.col(trg))

            src_val = F.when(F.col(src).isNull(), 0).otherwise(F.col(src))
            trg_val = F.when(F.col(trg).isNull(), 0).otherwise(F.col(trg))
            abs_diff = F.abs(src_val - trg_val)

            # difference != exact match, but within threshold
            diff_exceeds_threshold = abs_diff > column_threshold
            exact_match_conditions.append(exact_match)
            flag = (
                F.when(both_null, F.lit(0))
                .when(exact_match, F.lit(0))
                .when(diff_exceeds_threshold, F.lit(1))
                .otherwise(F.lit(0))
            )
            snowpark_df = snowpark_df.with_column(variance_col, abs_diff)
        elif (
            (is_date(src_dtype) and is_date(trg_dtype))
            or source_1_column.upper().endswith("_DATE")
            or source_2_column.upper().endswith("_DATE")
        ):
            # Normalize date formats: try '-' first, then '/'
            src_val = F.sql_expr(
                f"""
                COALESCE(
                    TRY_TO_DATE({src}, 'YYYY-MM-DD'),
                    TRY_TO_DATE({src}, 'YYYY/MM/DD'),
                    TRY_TO_DATE({src}, 'MM/DD/YYYY')
                )
                """
            )

            trg_val = F.sql_expr(
                f"""
                COALESCE(
                    TRY_TO_DATE({trg}, 'YYYY-MM-DD'),
                    TRY_TO_DATE({trg}, 'YYYY/MM/DD'),
                    TRY_TO_DATE({trg}, 'MM/DD/YYYY')
                )
                """
            )

            both_null = F.is_null(src_val) & F.is_null(trg_val)
            exact_match = both_null | (src_val == trg_val)

            # Days difference (absolute)
            diff_days = F.abs(F.datediff("day", src_val, trg_val))

            # Handle NULL diffs (similar to pandas `mask_nan` logic)
            diff_days = F.when(
                diff_days.isNull(),
                F.datediff(
                    "day",
                    F.coalesce(src_val, trg_val),
                    F.to_date(F.lit("1970-01-01")),
                ),
            ).otherwise(diff_days)
            diff_days = F.abs(diff_days)

            diff_exceeds_threshold = diff_days > column_threshold
            exact_match_conditions.append(exact_match)

            flag = (
                F.when(both_null, F.lit(0))
                .when(exact_match, F.lit(0))
                .when(diff_exceeds_threshold, F.lit(1))
                .otherwise(F.lit(0))
            )

            # Store normalized variance (day diff)
            snowpark_df = snowpark_df.with_column(variance_col, diff_days)

            # Overwrite with normalized YYYY-MM-DD strings
            snowpark_df = snowpark_df.with_column(
                src, F.to_varchar(src_val, F.lit("YYYY-MM-DD"))
            )
            snowpark_df = snowpark_df.with_column(
                trg, F.to_varchar(trg_val, F.lit("YYYY-MM-DD"))
            )
        else:
            both_null = F.col(src).isNull() & F.col(trg).isNull()
            equal_non_null = (
                F.col(src).isNotNull()
                & F.col(trg).isNotNull()
                & (F.col(src) == F.col(trg))
            )
            exact_match = both_null | equal_non_null
            if (
                variance_col not in snowpark_df.columns
                or not variance_col.startswith("VARIANCE_")
            ):
                variance_val = F.when(exact_match, F.lit("NO")).otherwise(
                    F.lit("YES")
                )
                snowpark_df = snowpark_df.with_column(
                    variance_col, variance_val
                )
            else:
                mask_empty = F.is_null(snowpark_df[variance_col]) | (
                    snowpark_df[variance_col] == ""
                )
                distinct_mask_vals = (
                    snowpark_df
                    .select(mask_empty.alias("mask_empty"))
                    .distinct()
                    .collect()
                )

                exact_match = F.coalesce(
                    exact_match, F.lit(False)
                ) | F.coalesce(snowpark_df[variance_col] == "NO", F.lit(False))

                distinct_exact_match = (
                    snowpark_df
                    .select(exact_match.alias("exact_match"))
                    .distinct()
                    .collect()
                )

                snowpark_df = snowpark_df.with_column(
                    variance_col,
                    F.when(mask_empty & exact_match, F.lit("NO"))
                    .when(mask_empty & ~exact_match, F.lit("YES"))
                    .otherwise(F.col(variance_col)),
                )
            flag = F.when(
                ~F.coalesce(exact_match, F.lit(False)), F.lit(1)
            ).otherwise(F.lit(0))
            exact_match_conditions.append(exact_match)

        snowpark_df = snowpark_df.with_column(flag_col, flag)
        flag_columns.append(flag_col)

    logger.info("Compute Comparison status/Exposure Bucket/KEDB Status")
    # Add mismatch count column
    snowpark_df = snowpark_df.with_column(
        "MISMATCH_COUNT", sum(F.col(col) for col in flag_columns)
    )
    snowpark_df = snowpark_df.with_column(
        "COMPARISON_STATUS",
        F.when(F.col("MISMATCH_COUNT") == 0, F.lit("Clean")),
    )
    snowpark_df = compute_additional_metadata_sp(
        zero_threshold_diff_df=snowpark_df,
        source_check_columns=source_check_columns,
        target_check_columns=target_check_columns,
    )
    filtered_merged_matched_df = snowpark_df.filter(
        reduce(lambda x, y: x & y, exact_match_conditions)
    )
    zero_threshold_diff_df = snowpark_df.filter(
        ~reduce(lambda x, y: x & y, exact_match_conditions)
    )
    exact_match_count = filtered_merged_matched_df.count()
    # Drop Canonical Columns
    canon_cols = [c for c in snowpark_df.columns if c.endswith("_CANON")]
    if canon_cols:
        snowpark_df = snowpark_df.drop(*canon_cols)
        filtered_merged_matched_df = filtered_merged_matched_df.drop(
            *canon_cols
        )
        zero_threshold_diff_df = zero_threshold_diff_df.drop(*canon_cols)

    logger.info("Dump diff and matched data to DB")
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
        filtered_merged_unmatched_df = snowpark_df
    else:
        filtered_merged_unmatched_df = snowpark_df.filter(
            F.col("MISMATCH_COUNT") > 0
        )

    result_diff_columns = filtered_merged_unmatched_df.columns
    threshold_breach_counts = filtered_merged_unmatched_df.count()
    row_differences_count = dataframe_count - exact_match_count

    return (
        exact_match_count,
        result_diff_columns,
        row_differences_count,
        filtered_merged_unmatched_df,
        threshold_breach_counts,
    )


def get_only_source_count(
    df1: SnowparkDataFrame,
    df2: SnowparkDataFrame,
    source_key_columns,
    target_key_columns,
    join_condition,
    diff_data_df: SnowparkDataFrame,
    uid: str = None,
    output_dir: str = None,
):
    """
    Get only source count
    """

    # Create output paths
    diff_dir = os.path.join(f"{output_dir}/tmp/{uid}", "diff_result")
    src1_dir = os.path.join(f"{output_dir}/tmp/{uid}", "only_src1")
    src2_dir = os.path.join(f"{output_dir}/tmp/{uid}", "only_src2")

    os.makedirs(diff_dir, exist_ok=True)
    os.makedirs(src1_dir, exist_ok=True)
    os.makedirs(src2_dir, exist_ok=True)

    diff_path = os.path.join(diff_dir, "part-00000.parquet")
    src1_path = os.path.join(src1_dir, "part-00000.parquet")
    src2_path = os.path.join(src2_dir, "part-00000.parquet")

    # Only in source1
    t0 = time.time()
    only_src1_df = df1.join(df2, join_condition, "left_anti")
    only_src1_selected_df = only_src1_df.select(*source_key_columns)
    logger.info(
        "Only-source1 join completed in %.2fs.",
        round(time.time() - t0, 2),
    )
    log_and_record_stage(
        "Only-source1 join", round(time.time() - t0, 2), "snowpark", "snowpark"
    )

    t1 = time.time()
    only_src1_df_count = only_src1_df.count()
    logger.info(
        "Only-source1 count completed in %.2fs.",
        round(time.time() - t1, 2),
    )
    log_and_record_stage(
        "Only-source1 count",
        round(time.time() - t1, 2),
        "snowpark",
        "snowpark",
    )

    # Only in source2
    t2 = time.time()
    only_src2_df = df2.join(df1, join_condition, "left_anti")
    only_src2_selected_df = only_src2_df.select(
        *[f"{k}_SRC2" for k in target_key_columns]
    )
    logger.info(
        "Only-source2 join completed in %.2fs.",
        round(time.time() - t2, 2),
    )
    log_and_record_stage(
        "Only-source2 join", round(time.time() - t2, 2), "snowpark", "snowpark"
    )

    t3 = time.time()
    only_src2_df_count = only_src2_df.count()
    logger.info(
        "Only-source1 count completed in %.2fs.",
        round(time.time() - t1, 2),
    )
    log_and_record_stage(
        "Only-source2 count",
        round(time.time() - t3, 2),
        "snowpark",
        "snowpark",
    )

    t4 = time.time()
    diff_data_df.to_pandas().to_parquet(diff_path, index=False)
    only_src1_selected_df.to_pandas().to_parquet(src1_path, index=False)
    only_src2_selected_df.to_pandas().to_parquet(src2_path, index=False)

    log_and_record_stage(
        "Dataframes write to Parquet",
        round(time.time() - t4, 2),
        "snowpark",
        "snowpark",
    )

    return (
        diff_dir,
        src1_dir,
        src2_dir,
        only_src1_df_count,
        only_src2_df_count,
    )


def snowpark_store_attr_in_parquet(
    attribution_df: SnowparkDataFrame,
    uid: str = None,
    output_dir: str = None,
):
    """
    Store attribution dataframe in parquet
    """

    # Create output paths
    t0 = time.time()
    attr_dir = os.path.join(
        f"{output_dir}/tmp/attribution/{uid}", "attr_result"
    )
    os.makedirs(attr_dir, exist_ok=True)
    attr_path = os.path.join(attr_dir, "part-00000.parquet")
    attribution_df.to_pandas().to_parquet(attr_path, index=False)

    log_and_record_stage(
        "Attribution Dataframes write to Parquet",
        round(time.time() - t0, 2),
        "snowpark",
        "snowpark",
    )

    return attr_dir
