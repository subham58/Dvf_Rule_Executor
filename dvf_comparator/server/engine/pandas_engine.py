"""
Pandas Engine executor
"""

import os
import time
from typing import Optional
import pandas as pd
import numpy as np
from dvf_comparator.server.internals.logger import log as logger
from dvf_comparator.server.code.database_ops.insert_relation import (
    save_diff_data_to_db,
)
from dvf_comparator.server.utils.colmapping_utils import build_canonical_map
from dvf_comparator.engine_utils.algorithm_utils import (
    compute_additional_metadata_pd,
)
from dvf_comparator.server.utils.validation_utils import (
    sanitize_pandas_for_snowflake,
)
from dvf_comparator.algo_summary_report.log_stage import log_and_record_stage


def get_pandas_intersection_df(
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
    Generate intersection DataFrame for Pandas.

    Returns:
        result_df: DataFrame with matched rows and interleaved source/target check columns
        join_keys: List of tuples representing the mapping used for join
        df1: renamed source DataFrame
        df2: renamed target DataFrame
    """
    # Rename target (df2) key columns
    df2 = df2.rename(columns={k: f"{k}_SRC2" for k in target_key_columns})

    # Rename df1 check columns
    df1 = df1.rename(
        columns={
            c: f"{c}_SRC1"
            for c in source_check_columns + source_additional_columns
        }
    )

    # Rename df2 check columns, excluding key columns
    df2 = df2.rename(
        columns={
            c: f"{c}_SRC2"
            for c in target_check_columns + target_additional_columns
            if c not in target_key_columns
        }
    )

    # Build join key mapping
    left_keys = source_key_columns
    right_keys = [f"{k}_SRC2" for k in target_key_columns]

    # Perform the join
    intersection_df = df1.merge(
        df2, how="inner", left_on=left_keys, right_on=right_keys
    )

    # Create interleaved check columns
    interleaved_cols = []
    for s_col, t_col in zip(source_check_columns, target_check_columns):
        interleaved_cols.append(f"{s_col}_SRC1")
        interleaved_cols.append(f"{t_col}_SRC2")
    for s_col, t_col in zip(
        source_additional_columns, target_additional_columns
    ):
        interleaved_cols.append(f"{s_col}_SRC1")
        interleaved_cols.append(f"{t_col}_SRC2")

    # Final result columns: keys + interleaved check columns
    result_df = intersection_df[source_key_columns + interleaved_cols]
    return result_df, df1, df2


def pandas_difference_count(
    df: pd.DataFrame,
    source_check_columns,
    threshold,
    target_check_columns,
    rule_name: str,
    global_run_id: str,
    rule_run_id: str,
    dvf_snf_creds: dict[str, str],
    rule_config_name: str = None,
    column_thresholds=None,
    col_mappings: Optional[list[list[list[str]]]] = None,
    value_equivalence_mappings: Optional[dict[str, str]] = None,
    compute_sec_reports: Optional[bool] = False,
):
    """
    Compare two sets of columns in a Pandas DataFrame and return mismatch info
    similar to PySpark logic. Only mismatching rows are returned.
    """

    # Normalize thresholds
    dataframe_count = len(df)
    column_thresholds = {
        k.upper(): v for k, v in (column_thresholds or {}).items()
    }

    threshold_breach_counts = 0
    flag_columns = []
    all_exact_matches = []

    # Work on a copy of df to avoid changing original
    df_orig = df.copy()
    df_copy = df.copy()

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
                    for col_pair, s_val, t_val in zip(cols, src_vals, trg_vals):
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
        consumed_mask = pd.DataFrame(
            False, index=df_orig.index, columns=df_orig.columns
        )

        # Step 5: For each mapping, build mask and apply all-or-nothing variance
        for mid in sorted_mids:
            mapping = mappings[mid]
            mask = pd.Series(True, index=df_orig.index)

            # Build mask: all column-pairs must match
            for (src_col, trg_col), (s_val, t_val) in mapping.items():
                mask &= (df_copy[src_col] == s_val) & (df_copy[trg_col] == t_val)
                mask &= ~consumed_mask[src_col]
                mask &= ~consumed_mask[trg_col]

            # Apply all-or-nothing variance
            for src_col, trg_col in mapping.keys():
                src_base = src_col[:-5] if src_col.endswith("_SRC1") else src_col
                trg_base = trg_col[:-5] if trg_col.endswith("_SRC2") else trg_col
                variance_col = (
                    f"VARIANCE_{src_col}_{trg_col}".upper()
                    if src_base != trg_base
                    else f"VARIANCE_{src_base}".upper()
                )
                df_orig.loc[mask, variance_col] = "NO"
                # mark consumed rows
                consumed_mask.loc[mask, src_col] = True
                consumed_mask.loc[mask, trg_col] = True

    for src_col, trg_col in zip(source_check_columns, target_check_columns):
        src_name = f"{src_col}_SRC1"
        trg_name = f"{trg_col}_SRC2"
        base_col = src_col.upper()
        threshold_val = column_thresholds.get(base_col, threshold)

        # Initialize flag and variance column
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
        flag_series = pd.Series(0, index=df_copy.index)

        if np.issubdtype(df_copy[src_name].dtype, np.number) and np.issubdtype(
            df_copy[trg_name].dtype, np.number
        ):
            # Replace NaNs with 0s for numeric comparison
            src_is_null = df_copy[src_name].isna()
            trg_is_null = df_copy[trg_name].isna()
            both_null = src_is_null & trg_is_null

            # Replace NaNs with 0 only *after* identifying nulls
            src_val = df_copy[src_name].fillna(0)
            trg_val = df_copy[trg_name].fillna(0)

            diff = src_val.combine(
                trg_val, lambda a, b: round(abs(float(a) - float(b)), 10)
            )

            if variance_col not in df_orig.columns or not variance_col.startswith("VARIANCE_"):
                df_orig[variance_col] = diff

            diff_exceeds_threshold = diff > threshold_val
            match = both_null | ~diff_exceeds_threshold
            exact_match = both_null | (df_copy[src_name] == df_copy[trg_name])
            all_exact_matches.append(exact_match)
            flag_series = (~match).astype(int)
        elif (
            np.issubdtype(df_copy[src_name].dtype, np.datetime64)
            or np.issubdtype(df_copy[trg_name].dtype, np.datetime64)
            or src_col.upper().endswith("_DATE")
            or trg_col.upper().endswith("_DATE")
        ):
            src_val = pd.to_datetime(
                df_copy[src_name], errors="coerce", dayfirst=False
            )
            trg_val = pd.to_datetime(
                df_copy[trg_name], errors="coerce", dayfirst=False
            )

            both_null = src_val.isna() & trg_val.isna()

            diff = (src_val - trg_val).dt.days.abs()
            mask_nan = diff.isna()
            diff.loc[mask_nan] = (
                src_val.fillna(trg_val).sub(pd.Timestamp("1970-01-01")).dt.days
            )
            if variance_col not in df_orig.columns or not variance_col.startswith("VARIANCE_"):
                df_orig[variance_col] = diff

            diff_exceeds_threshold = diff > threshold_val
            match = both_null | ~diff_exceeds_threshold
            exact_match = both_null | (src_val == trg_val)
            all_exact_matches.append(exact_match)
            flag_series = (~match).astype(int)
            df_orig[src_name] = src_val.dt.strftime("%Y-%m-%d").fillna("")
            df_orig[trg_name] = trg_val.dt.strftime("%Y-%m-%d").fillna("")
        else:
            # Null-safe equality check
            both_null = df_copy[src_name].isna() & df_copy[trg_name].isna()
            equal_non_null = (
                df_copy[src_name].notna()
                & df_copy[trg_name].notna()
                & (df_copy[src_name] == df_copy[trg_name])
            )
            exact_match = both_null | equal_non_null
            if variance_col not in df_orig.columns or not variance_col.startswith("VARIANCE_"):
                df_orig[variance_col] = np.where(exact_match, "NO", "YES")
            else:
                mask_empty = df_orig[variance_col].isna() | (
                    df_orig[variance_col] == ""
                )
                exact_match = exact_match | (df_orig[variance_col] == "NO")
                df_orig.loc[mask_empty, variance_col] = np.where(
                    exact_match[mask_empty], "NO", "YES"
                )
            all_exact_matches.append(exact_match)
            flag_series = (~exact_match).astype(int)

        df_orig[flag_col] = flag_series
        flag_columns.append(flag_col)

    # Row-level exact match: only count rows where all columns match
    if all_exact_matches:
        overall_exact_match_mask = np.logical_and.reduce(
            [mask.values for mask in all_exact_matches]
        )
        exact_match_count = int(np.sum(overall_exact_match_mask))
    else:
        exact_match_count = 0
    zero_threshold_diff_df = df_orig[~overall_exact_match_mask].copy()

    # Add mismatch count column
    df_orig["MISMATCH_COUNT"] = df_orig[flag_columns].sum(axis=1)

    # 1st comparison status -> Clean
    df_orig.loc[df_orig["MISMATCH_COUNT"] == 0, "COMPARISON_STATUS"] = "Clean"

    logger.info("Compute Comparison status/Exposure Bucket/KEDB Status")
    updated_orig_df = compute_additional_metadata_pd(
        df_orig=df_orig,
        source_check_columns=source_check_columns,
        target_check_columns=target_check_columns,
    )

    # Step 1: Filter rows where MISMATCH_COUNT > 0
    if compute_sec_reports:
        filtered_mismatch_df = updated_orig_df
    else:
        filtered_mismatch_df = updated_orig_df[df_orig["MISMATCH_COUNT"] > 0]

    logger.info("Save Diff result in DB")
    save_diff_data_to_db(
        diff_data_df=df_orig[~overall_exact_match_mask].copy(),
        matched_data_df=df_orig[overall_exact_match_mask].copy(),
        rule_name=rule_name,
        rule_config_name=rule_config_name,
        global_run_id=global_run_id,
        rule_run_id=rule_run_id,
        dvf_snf_creds=dvf_snf_creds,
    )

    # count row level mismatch count
    row_differences_count = dataframe_count - exact_match_count
    threshold_breach_counts = zero_threshold_diff_df.shape[0]

    return (
        exact_match_count,
        row_differences_count,
        filtered_mismatch_df.columns.tolist(),
        filtered_mismatch_df,
        threshold_breach_counts,
    )


def get_pandas_only_source_count(
    df1: pd.DataFrame,
    df2: pd.DataFrame,
    source_key_columns: list,
    target_key_columns: list,
    diff_data_df: pd.DataFrame,
    uid: str = None,
    output_dir: str = None,
):
    """
    Get only-source counts using Pandas
    """
    target_key_columns = [f"{col}_SRC2" for col in target_key_columns]

    # Create output directories
    diff_dir = os.path.join(f"{output_dir}/tmp/{uid}", "diff_result")
    src1_dir = os.path.join(f"{output_dir}/tmp/{uid}", "only_src1")
    src2_dir = os.path.join(f"{output_dir}/tmp/{uid}", "only_src2")

    os.makedirs(diff_dir, exist_ok=True)
    os.makedirs(src1_dir, exist_ok=True)
    os.makedirs(src2_dir, exist_ok=True)

    diff_path = os.path.join(diff_dir, "part-00000.parquet")
    src1_path = os.path.join(src1_dir, "part-00000.parquet")
    src2_path = os.path.join(src2_dir, "part-00000.parquet")

    # --- Only in source1
    t0 = time.time()
    only_src1_df = df1.merge(
        df2,
        how="left",
        left_on=source_key_columns,
        right_on=target_key_columns,
        indicator=True,
    )
    only_src1_df = only_src1_df[only_src1_df["_merge"] == "left_only"]
    only_src1_selected_df = only_src1_df[source_key_columns]
    only_src1_df_count = len(only_src1_selected_df)
    logger.info(
        "Only-source1 join & count completed in %.2fs.",
        round(time.time() - t0, 2),
    )

    # --- Only in source2
    t1 = time.time()
    only_src2_df = df2.merge(
        df1,
        how="left",
        left_on=target_key_columns,
        right_on=source_key_columns,
        indicator=True,
    )
    only_src2_df = only_src2_df[only_src2_df["_merge"] == "left_only"]
    only_src2_selected_df = only_src2_df[target_key_columns]
    only_src2_df_count = len(only_src2_selected_df)
    logger.info(
        "Only-source2 join & count completed in %.2fs.",
        round(time.time() - t1, 2),
    )

    # --- Write all three to parquet
    t2 = time.time()
    diff_data_df = sanitize_pandas_for_snowflake(diff_data_df)
    only_src1_selected_df = sanitize_pandas_for_snowflake(
        only_src1_selected_df
    )
    only_src2_selected_df = sanitize_pandas_for_snowflake(
        only_src2_selected_df
    )
    diff_data_df.to_parquet(diff_path, index=False)
    only_src1_selected_df.to_parquet(src1_path, index=False)
    only_src2_selected_df.to_parquet(src2_path, index=False)
    logger.info(
        "Parquet write completed in %.2fs.", round(time.time() - t2, 2)
    )

    return (
        diff_dir,
        src1_dir,
        src2_dir,
        only_src1_df_count,
        only_src2_df_count,
    )


def pandas_store_attr_in_parquet(
    attribution_df: pd.DataFrame,
    uid: str = None,
    output_dir: str = None,
):
    """
    Store attribution dataframe in parquet
    """
    # Create output paths
    t0 = time.time()

    # Create output directories
    attr_dir = os.path.join(
        f"{output_dir}/tmp/attribution/{uid}", "attr_result"
    )

    os.makedirs(attr_dir, exist_ok=True)
    attr_path = os.path.join(attr_dir, "part-00000.parquet")
    attribution_df = sanitize_pandas_for_snowflake(attribution_df)
    attribution_df.to_parquet(attr_path, index=False)
    log_and_record_stage(
        "Attribution Dataframes write to Parquet",
        round(time.time() - t0, 2),
        "pandas",
        "pandas",
    )

    return attr_dir
