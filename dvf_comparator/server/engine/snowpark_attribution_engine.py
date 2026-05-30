"""
Snowpark Attribution Engine
"""

import datetime
from functools import reduce
from operator import or_
from typing import List, Dict, Optional, Union, Type
from snowflake.snowpark.functions import (
    col,
    row_number,
    when,
    call_function,
    array_construct,
    array_union,
    count_distinct,
    max as sf_max,
    coalesce,
    current_timestamp,
)
from snowflake.snowpark.window import Window
from snowflake.snowpark.session import Session as SnowParkSession
from snowflake.snowpark import DataFrame as SnowParkDataFrame
from snowflake.snowpark.functions import lit as snowpark_lit
from snowflake.snowpark.exceptions import SnowparkSQLException
from dvf_comparator.server.internals.logger import log as logger
from dvf_comparator.server.exceptions.dvf_exceptions import (
    KeyValidationError,
    MissingColumnError,
)
from dvf_comparator.engine_utils.attribution_utils import compute_start_time
from dvf_comparator.server.internals.constants import RuleKeys as K
from dvf_comparator.database.snowflake_conn import SnowflakeConnectionManager
from dvf_comparator.database.factory_conn import get_connection_manager_class


def table_exists(session, table_name: str) -> bool:
    """
    Check if a table exists in the current session's database/schema.
    """
    return session.sql(f"SHOW TABLES LIKE '{table_name}'").first() is not None


def find_causes_recursively(rc, dep_metadata, visited):
    """
    Find root causes recursively
    """
    if rc in visited:
        return snowpark_lit([])
    visited.add(rc)

    src_cols = dep_metadata[rc]["source_one_check_columns"]
    trg_cols = dep_metadata[rc]["source_two_check_columns"]
    depends_on = dep_metadata[rc].get("depends_on", [])
    suffixes = [
        src if src == trg else f"{src}_SRC1_{trg}_SRC2"
        for src, trg in zip(src_cols, trg_cols)
    ]
    flag_expr = reduce(
        lambda a, b: a | b, [col(f"_SYSFLAG_{s}") == 1 for s in suffixes]
    )
    causes_expr = array_construct()

    # Step 1: For each check column in this RC, check if _SYSFLAG is 1
    for src_col, trg_col in zip(src_cols, trg_cols):
        suffix = (
            src_col if src_col == trg_col else f"{src_col}_SRC1_{trg_col}_SRC2"
        )
        suffix_rootcause = (
            src_col if src_col == trg_col else f"{src_col}_SRC1,{trg_col}_SRC2"
        )
        sysflag_col = col(f"_SYSFLAG_{suffix}")

        # Check if column exists in df and is flagged
        causes_expr = array_union(
            causes_expr,
            when(
                sysflag_col == 1,
                array_construct(snowpark_lit(suffix_rootcause.upper())),
            ).otherwise(array_construct()),
        )

    for parent_rc in depends_on:
        parent_expr = find_causes_recursively(parent_rc, dep_metadata, visited)
        causes_expr = array_union(causes_expr, parent_expr)

    return when(flag_expr, causes_expr).otherwise(array_construct())


def get_sp_latest_run_ids(
    snf_session: SnowParkSession,
    rc_list: List[str],
    attribution_mode: str,
    timeframe: Optional[str] = None,
) -> Union[SnowParkDataFrame, None]:
    """
    Get latest rule run ids wrt rule config ids
    """
    try:
        if not rc_list:
            raise KeyValidationError(
                "rc_list cannot be empty while fetching latest run IDs"
            )
        stats_df = snf_session.table("RULE_RUN_STATS").filter(
            col("RULE_EXEC_NAME").isin(rc_list)
        )
        if attribution_mode == "strict":
            start_time = compute_start_time(timeframe)
            stats_df = stats_df.filter(col("ROW_INSERT_DATE") >= start_time)
        global_id_df = (
            stats_df.group_by("GLOBAL_RUN_ID")
            .agg(
                count_distinct("RULE_EXEC_NAME").alias("RC_COUNT"),
                sf_max("ROW_INSERT_DATE").alias("MAX_DATE"),
            )
            .filter(col("RC_COUNT") == len(rc_list))
        )
        window_spec = Window.order_by(col("MAX_DATE").desc())
        ranked_globals = global_id_df.with_column(
            "RN", row_number().over(window_spec)
        )
        latest_global = ranked_globals.filter(col("RN") == 1).select(
            "GLOBAL_RUN_ID"
        )
        latest_rule_run_df = stats_df.join(
            latest_global, on="GLOBAL_RUN_ID", how="inner"
        ).select(
            "RULE_EXEC_NAME", "GLOBAL_RUN_ID", "RULE_RUN_ID", "ROW_INSERT_DATE"
        )
        if latest_rule_run_df.count() == 0:
            logger.info(
                "No matching snapshots found for rc_list=%s within timeframe/mode",
                rc_list,
            )
            return None
        latest_rule_run_df.show()
        return latest_rule_run_df
    except SnowparkSQLException as e:
        logger.exception(
            "Snowflake SQL error while fetching latest run IDs: %s", e
        )
        raise
    except (KeyValidationError, MissingColumnError):
        raise
    except Exception as e:
        logger.exception("Unexpected error in get_latest_run_ids: %s", e)
        raise


def load_sp_latest_snapshots(
    snf_session: SnowParkSession,
    latest_run_df: SnowParkDataFrame,
    rc_list: list[str],
):
    """
    Load all snapshots in snowparkdf wrt rule_run_id
    """
    try:
        if not rc_list:
            raise KeyValidationError(
                "rc_list cannot be empty while loading snapshots"
            )
        diff_snapshots = {}
        matched_snapshots = {}
        for rc_id in rc_list:
            snap_df = snf_session.table(f"SNAPSHOT_DIFF_{rc_id.upper()}")
            run_df = latest_run_df.filter(
                col("RULE_EXEC_NAME") == snowpark_lit(rc_id)
            )

            diff_joined = snap_df.join(
                run_df,
                snap_df["RULE_RUN_ID"] == run_df["RULE_RUN_ID"],
                how="inner",
            )
            diff_snapshots[rc_id] = diff_joined

            # Matched snapshot table
            matched_tbl = f"SNAPSHOT_MATCHED_{rc_id.upper()}"
            if table_exists(snf_session, matched_tbl):
                matched_df = snf_session.table(matched_tbl)
                matched_joined = matched_df.join(
                    run_df,
                    matched_df["RULE_RUN_ID"] == run_df["RULE_RUN_ID"],
                    how="inner",
                )
                matched_snapshots[rc_id] = matched_joined
            else:
                logger.warning("Matched snapshot missing for %s", rc_id)
        return diff_snapshots, matched_snapshots
    except (KeyValidationError, MissingColumnError):
        raise
    except SnowparkSQLException as e:
        if "Object" in str(e) and "does not exist" in str(e):
            logger.error("Snapshot table missing: %s", e)
            return {}, {}
    except Exception as e:
        logger.exception("Unexpected error in load_latest_snapshots: %s", e)
        raise
    logger.info("Finished attribution.")


def track_sp_snapshots_timestamps(
    dep_metadata: Dict[str, Dict],
    latest_run_df: SnowParkDataFrame,
):
    """
    Track the timestamps of precomputed snapshots
    """
    for rc, metadata in dep_metadata.items():
        filtered_df = latest_run_df.filter(
            latest_run_df["RULE_EXEC_NAME"] == rc
        )
        # We are using .collect() this to load snowpark dataframe to our driver's
        # memory, only using this as we have minimal rows
        rows = filtered_df.collect()
        row_insert_date = rows[0]["ROW_INSERT_DATE"] if rows else None
        metadata.update(
            {
                "snapshot_computed_time": (
                    row_insert_date.astimezone()
                    .replace(microsecond=0)
                    .isoformat()
                    + f" ({row_insert_date.astimezone().tzname()})"
                    if row_insert_date
                    else "UNKNOWN"
                ),
            }
        )
    return dep_metadata


def build_sp_attribution_output(
    topological_order: List[str],
    dep_metadata: Dict[str, Dict],
    diff_snapshots: Dict[str, SnowParkDataFrame],
    matched_snapshots: Dict[str, SnowParkDataFrame],
    global_run_id: str,
    rule_run_id: str,
    target_table: str,
    row_insert_date: datetime = current_timestamp(),
    dvf_snf_creds: dict = None,
    row_insert_by: str = "system",
) -> SnowParkDataFrame:
    """
    Build attribution dataframe
    """
    # Validate key columns
    all_key_columns = [
        tuple(dep_metadata[rule]["key_columns"]) for rule in topological_order
    ]
    if len(set(all_key_columns)) != 1:
        raise ValueError(
            f"Inconsistent key_columns across rule configs: {all_key_columns}"
        )

    # Step 1: Get final RC name
    final_rc = topological_order[-1]
    final_snapshot_df = diff_snapshots[final_rc]
    final_src_cols = dep_metadata[final_rc]["source_one_check_columns"]
    final_trg_cols = dep_metadata[final_rc]["source_two_check_columns"]
    key_columns = dep_metadata[final_rc]["key_columns"]

    # Step 3: Join with each parent snapshot using key_columns
    idx = topological_order.index(final_rc)
    parent_rcs = topological_order[:idx]
    joined_df = final_snapshot_df

    for parent in parent_rcs:
        parent_cols_to_select = list(key_columns)
        parent_snapshot = diff_snapshots[parent]
        src_cols = dep_metadata[parent]["source_one_check_columns"]
        trg_cols = dep_metadata[parent]["source_two_check_columns"]

        # Only select needed columns from parent
        for src_col, trg_col in zip(src_cols, trg_cols):
            parent_cols_to_select.extend(
                [f"{src_col}_SRC1", f"{trg_col}_SRC2"]
            )
            suffix = (
                src_col
                if src_col == trg_col
                else f"{src_col}_SRC1_{trg_col}_SRC2"
            )
            parent_cols_to_select.extend(
                [f"_SYSFLAG_{suffix}", f"VARIANCE_{suffix}"]
            )
        parent_snapshot_sel = parent_snapshot.select(
            [col(c) for c in parent_cols_to_select]
        )

        # Join
        joined_df = joined_df.join(
            parent_snapshot_sel, on=key_columns, how="left"
        )

        if parent not in matched_snapshots:
            continue

        match_df = matched_snapshots[parent]
        match_cols_to_select = parent_cols_to_select
        match_df_sel = match_df.select(
            *[
                col(c) if c in key_columns else col(c).alias(f"{c}_right")
                for c in match_cols_to_select
            ]
        )

        # join just to get fill-in values
        joined_df = joined_df.join(match_df_sel, on=key_columns, how="left")

        # for each SRC column, fill NaNs
        for src_col, trg_col in zip(src_cols, trg_cols):
            suffix = (
                src_col
                if src_col == trg_col
                else f"{src_col}_SRC1_{trg_col}_SRC2"
            )

            for c in [
                f"{src_col}_SRC1",
                f"{trg_col}_SRC2",
                f"VARIANCE_{suffix}",
            ]:
                joined_df = joined_df.with_column(
                    c, coalesce(col(c), col(f"{c}_right"))
                )

        # drop the extra right-hand-side cols
        joined_df = joined_df.drop(
            *[
                f"{c}_right"
                for c in match_cols_to_select
                if c not in key_columns
            ]
        )

    # Step 4: Add root_cause column
    # For each parent check column, check if _SYSFLAG_<col> == 1, and collect column names
    visited = set()
    dependent_rcs = dep_metadata[final_rc].get("depends_on", [])

    # Build recursive cause expression across all dependencies
    root_cause_expr = array_construct()
    for dep_rc in dependent_rcs:
        expr = find_causes_recursively(dep_rc, dep_metadata, visited)
        root_cause_expr = array_union(root_cause_expr, expr)

    logger.info("Root cause expression built.")

    # Compact and convert array to string
    compacted_array = call_function("ARRAY_COMPACT", root_cause_expr)

    root_cause_str = call_function(
        "ARRAY_TO_STRING", compacted_array, snowpark_lit(",")
    )
    root_cause_final = when(
        (root_cause_str.is_null()) | (root_cause_str == ""),
        snowpark_lit("UNKNOWN"),
    ).otherwise(root_cause_str)

    # Add ROOT_CAUSE column to DataFrame
    joined_df = joined_df.with_column("ROOT_CAUSE", root_cause_final)
    logger.info("Final joined df with ROOT_CAUSE added.")

    # Drop helper columns
    columns_to_drop = [
        c
        for c in joined_df.columns
        if c.strip('"').upper().endswith("RULE_RUN_ID")
        or c.strip('"').upper().endswith("GLOBAL_RUN_ID")
        or c.strip('"').upper().endswith("ROW_INSERT_DATE")
        or c.strip('"') in ("RULE_EXEC_NAME")
        or c.strip('"') in ("MISMATCH_COUNT")
    ]
    joined_df = joined_df.drop(*columns_to_drop)

    joined_df = joined_df.with_column(
        "ROOT_CAUSE",
        when(
            joined_df["COMPARISON_STATUS"] == "Missing in Aladdin",
            snowpark_lit("Missing_Security"),
        ).otherwise(joined_df["ROOT_CAUSE"]),
    )

    final_df = (
        joined_df.with_column("ROW_INSERT_BY", snowpark_lit(row_insert_by))
    )

    # Step 2 Filter rows where any final RC _SYSFLAG_<check_column> == 1
    sysflag_conditions = []
    for src_col, trg_col in zip(final_src_cols, final_trg_cols):
        suffix = (
            src_col if src_col == trg_col else f"{src_col}_SRC1_{trg_col}_SRC2"
        )
        sysflag_conditions.append(col(f"_SYSFLAG_{suffix}") == 1)
    combined_condition = reduce(or_, sysflag_conditions)
    filtered_df = joined_df.filter(combined_condition)

    if final_df is not None:
        snowflake_cls: Type[SnowflakeConnectionManager] = (
            get_connection_manager_class(K.Miscellaneous.SNOWFLAKE)
        )
        with snowflake_cls(**dvf_snf_creds) as snowflake_conn:
            snowflake_conn.create_diff_snapshot(
                df=final_df,
                relation_name=target_table,
                global_run_id=global_run_id,
                rule_run_id=rule_run_id,
                dvf_snf_creds=dvf_snf_creds,
            )
        logger.info("Attribution results written to %s", target_table)
    return filtered_df


def generate_revised_summary(
    topological_order: list,
    dep_metadata: dict,
    summary_data: list[tuple],
) -> list[tuple]:
    """
    Generate updated summary data for attribution reports.
    """
    final_rule_key = topological_order[-1]
    rule_name = dep_metadata[final_rule_key].get("rule_name", final_rule_key)
    report_rule_value = f"Attribution_{rule_name}"
    new_column_thresholds = {}
    for rule_key in reversed(topological_order):
        col_thresholds = dep_metadata.get(rule_key, {}).get(
            "column_thresholds", {}
        )
        if isinstance(col_thresholds, dict):
            new_column_thresholds.update(col_thresholds)

    overrides = {
        "Report Rule": report_rule_value,
        "Column Thresholds": new_column_thresholds,
    }
    updated_summary_data = [
        (label, overrides.get(label, value)) for label, value in summary_data
    ]

    return updated_summary_data
