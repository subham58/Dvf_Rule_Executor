"""
Pandas Attribution Engine
"""

from datetime import datetime
from typing import Optional
import pandas as pd
import numpy as np
from dvf_comparator.server.exceptions.dvf_exceptions import (
    KeyValidationError,
    MissingColumnError,
)
from dvf_comparator.server.internals.logger import log as logger
from dvf_comparator.engine_utils.attribution_utils import compute_start_time


def table_exists_pd(snf_conn, table_name: str) -> bool:
    """
    Check if a table exists in Snowflake (for Pandas connector usage).
    """
    try:
        query = f"SHOW TABLES LIKE '{table_name}'"
        rows = snf_conn.insert_or_fetch_rows(query)
        return bool(rows)
    except (AttributeError, TypeError, ValueError) as e:
        logger.exception(
            "Error while checking if table %s exists: %s", table_name, e
        )
        return False


def get_pd_latest_run_ids(
    snf_conn,
    rc_list: list[str],
    attribution_mode: str,
    timeframe: Optional[str] = None,
) -> pd.DataFrame | None:
    """
    Get latest rule run ids wrt rule config ids
    """
    try:
        if not rc_list:
            raise KeyValidationError(
                "rc_list cannot be empty while fetching latest run IDs"
            )
        # Step 1: Pull only relevant rows from RULE_RUN_STATS
        placeholders = ",".join(["%s"] * len(rc_list))
        query = f"""
            SELECT RULE_EXEC_NAME, GLOBAL_RUN_ID, RULE_RUN_ID, ROW_INSERT_DATE
            FROM dvf_wam.RULE_RUN_STATS
            WHERE RULE_EXEC_NAME IN ({placeholders})
        """
        stats_df = snf_conn.fetch_pandas_all(query, params=rc_list)

        if stats_df.empty:
            logger.info(
                "No stats rows after filtering rc_list/timeframe. rc_list=%s",
                rc_list,
            )
            return None

        # Step 2: Filter by timeframe if strict mode
        if attribution_mode == "strict":
            start_time = compute_start_time(timeframe)
            stats_df = stats_df[stats_df["ROW_INSERT_DATE"] >= start_time]

        if stats_df.empty:
            logger.info(
                "No stats rows after filtering rc_list/timeframe. rc_list=%s",
                rc_list,
            )
            return None

        # Step 3: Group by GLOBAL_RUN_ID and compute RC_COUNT, MAX_DATE
        global_id_df = (
            stats_df.groupby("GLOBAL_RUN_ID")
            .agg(
                RC_COUNT=("RULE_EXEC_NAME", "nunique"),
                MAX_DATE=("ROW_INSERT_DATE", "max"),
            )
            .reset_index()
        )

        # Step 4: Keep only groups covering all rc_list rules
        global_id_df = global_id_df[global_id_df["RC_COUNT"] == len(rc_list)]
        if global_id_df.empty:
            logger.info(
                "No matching GLOBAL_RUN_ID found covering all rules for rc_list=%s",
                rc_list,
            )
            return None

        # Step 5: Rank by MAX_DATE and pick latest GLOBAL_RUN_ID
        global_id_df = global_id_df.sort_values(
            "MAX_DATE", ascending=False
        ).reset_index(drop=True)
        latest_global_id = global_id_df.loc[0, "GLOBAL_RUN_ID"]

        # Step 6: Join back to stats_df to get RULE_RUN_IDs
        latest_rule_run_df = stats_df[
            stats_df["GLOBAL_RUN_ID"] == latest_global_id
        ][
            [
                "RULE_EXEC_NAME",
                "GLOBAL_RUN_ID",
                "RULE_RUN_ID",
                "ROW_INSERT_DATE",
            ]
        ].copy()

        if latest_rule_run_df.empty:
            logger.info(
                "No matching snapshots found for rc_list=%s within timeframe/mode",
                rc_list,
            )
            return None

        logger.info(
            "Latest run IDs fetched for GLOBAL_RUN_ID=%s", latest_global_id
        )
        return latest_rule_run_df

    except (KeyValidationError, MissingColumnError):
        raise
    except Exception as e:
        logger.exception("Unexpected error in get_latest_run_ids: %s", e)
        raise


def load_pd_latest_snapshots(
    snf_conn,
    latest_run_df: pd.DataFrame,
    rc_list: list[str],
) -> tuple[dict[str, pd.DataFrame], dict[str, pd.DataFrame]]:
    """
    Load all snapshots in pandas DataFrames wrt rule_run_id
    """
    try:
        if not rc_list:
            raise KeyValidationError(
                "rc_list cannot be empty while loading snapshots"
            )
        diff_snapshots = {}
        matched_snapshots = {}

        for rc_id in rc_list:
            run_ids = latest_run_df.loc[
                latest_run_df["RULE_EXEC_NAME"] == rc_id, "RULE_RUN_ID"
            ].tolist()
            if not run_ids:
                logger.warning("No run IDs found for rc_id=%s", rc_id)
                diff_snapshots[rc_id] = pd.DataFrame()
                matched_snapshots[rc_id] = pd.DataFrame()
                continue
            placeholders = ",".join([f"'{rid}'" for rid in run_ids])
            # --- Load diff snapshot
            diff_query = f"""
                SELECT *
                FROM dvf_wam.SNAPSHOT_DIFF_{rc_id.upper()}
                WHERE RULE_RUN_ID IN ({placeholders})
            """
            snap_df = snf_conn.fetch_pandas_all(diff_query)
            diff_snapshots[rc_id] = (
                snap_df if not snap_df.empty else pd.DataFrame()
            )

            # --- Load matched snapshot (only if table exists)
            matched_tbl = f"SNAPSHOT_MATCHED_{rc_id.upper()}"
            if table_exists_pd(snf_conn, matched_tbl):
                matched_query = f"""
                    SELECT *
                    FROM dvf_wam.{matched_tbl}
                    WHERE RULE_RUN_ID IN ({placeholders})
                """
                matched_df = snf_conn.fetch_pandas_all(matched_query)
                matched_snapshots[rc_id] = (
                    matched_df if not matched_df.empty else pd.DataFrame()
                )
            else:
                logger.warning("Matched snapshot missing for %s", rc_id)

        return diff_snapshots, matched_snapshots
    except (KeyValidationError, MissingColumnError):
        raise
    except Exception as e:
        logger.exception("Unexpected error in load_pd_latest_snapshots: %s", e)
        raise


def track_pd_snapshots_timestamps(
    dep_metadata: dict[str, dict],
    latest_run_df: pd.DataFrame,
) -> dict[str, dict]:
    """
    Track the timestamps of precomputed snapshots using Pandas DataFrame.
    """
    # Ensure ROW_INSERT_DATE is datetime
    if "ROW_INSERT_DATE" in latest_run_df.columns:
        latest_run_df["ROW_INSERT_DATE"] = pd.to_datetime(
            latest_run_df["ROW_INSERT_DATE"], errors="coerce"
        )
    local_tz = datetime.now().astimezone().tzinfo

    for rc, metadata in dep_metadata.items():
        filtered_df = latest_run_df[latest_run_df["RULE_EXEC_NAME"] == rc]

        row_insert_date = (
            filtered_df["ROW_INSERT_DATE"].iloc[0]
            if not filtered_df.empty
            else None
        )

        if row_insert_date is not None:
            # Ensure it's timezone-aware
            if row_insert_date.tzinfo is None:
                row_insert_date = row_insert_date.tz_localize("UTC")

            local_time = row_insert_date.tz_convert(local_tz)

            formatted_time = (
                local_time.replace(microsecond=0).isoformat()
                + f" ({local_time.tzname()})"
            )
        else:
            formatted_time = "UNKNOWN"
        metadata.update({"snapshot_computed_time": formatted_time})
    return dep_metadata


def build_root_cause(df, dep_metadata, final_rc):
    """
    Add ROOT_CAUSE column to df based on dep_metadata and _SYSFLAG columns.
    """
    visited = set()

    # Recursive function to collect all suffixes for a given RC
    def get_rc_suffixes(rc, visited):
        if rc in visited:
            return []
        visited.add(rc)

        suffixes = []
        src_cols = dep_metadata[rc]["source_one_check_columns"]
        trg_cols = dep_metadata[rc]["source_two_check_columns"]

        for s, t in zip(src_cols, trg_cols):
            suffixes.append(s.upper() if s == t else f"{s}_SRC1,{t}_SRC2".upper())

        for parent_rc in dep_metadata[rc].get("depends_on", []):
            suffixes.extend(get_rc_suffixes(parent_rc, visited))

        # Deduplicate while preserving order
        return list(dict.fromkeys(suffixes))

    # Get all relevant root cause suffixes
    dependent_rcs = dep_metadata[final_rc].get("depends_on", [])
    root_suffixes = []
    for dep_rc in dependent_rcs:
        root_suffixes.extend(get_rc_suffixes(dep_rc, visited))
    root_suffixes = list(dict.fromkeys(root_suffixes))

    # Initialize boolean DataFrame for all root cause flags
    root_cause_matrix = pd.DataFrame(
        False, index=df.index, columns=root_suffixes
    )

    # Populate the matrix by checking row-wise _SYSFLAG columns
    for rc in dep_metadata:
        if rc == final_rc:
            continue
        src_cols = dep_metadata[rc]["source_one_check_columns"]
        trg_cols = dep_metadata[rc]["source_two_check_columns"]
        for s, t in zip(src_cols, trg_cols):
            suffix_col = (
                f"_SYSFLAG_{s}" if s == t else f"_SYSFLAG_{s}_SRC1_{t}_SRC2"
            )
            root_cause_name = s if s == t else f"{s}_SRC1,{t}_SRC2"
            colname = suffix_col.upper()
            if colname in df.columns:
                root_cause_matrix[root_cause_name.upper()] |= df[colname] == 1

    # Convert boolean matrix into comma-separated root cause string per row
    df["ROOT_CAUSE"] = root_cause_matrix.apply(
        lambda row: (
            ",".join(root_cause_matrix.columns[row.values])
            if row.any()
            else "UNKNOWN"
        ),
        axis=1,
    )

    # Handle special case
    if "COMPARISON_STATUS" in df.columns:
        df["ROOT_CAUSE"] = np.where(
            df["COMPARISON_STATUS"] == "Missing in Aladdin",
            "Missing_Security",
            df["ROOT_CAUSE"],
        )

    return df


def build_pd_attribution_output(
    topological_order: list[str],
    dep_metadata: dict[str, dict],
    diff_snapshots: dict[str, pd.DataFrame],
    matched_snapshots: dict[str, pd.DataFrame],
    global_run_id: str,
    rule_run_id: str,
    target_table: str,
    snf_conn,
    row_insert_by: str = "system",
) -> pd.DataFrame:
    """
    Build attribution dataframe (Pandas version of build_sp_attribution_output).
    """
    all_key_columns = [
        tuple(dep_metadata[rule]["key_columns"]) for rule in topological_order
    ]
    if len(set(all_key_columns)) != 1:
        raise ValueError(
            f"Inconsistent key_columns across rule configs: {all_key_columns}"
        )

    # --- Step 1: Get final RC info ---
    final_rc = topological_order[-1]
    final_snapshot_df = diff_snapshots[final_rc].copy()
    final_src_cols = dep_metadata[final_rc]["source_one_check_columns"]
    final_trg_cols = dep_metadata[final_rc]["source_two_check_columns"]
    key_columns = [c.upper() for c in dep_metadata[final_rc]["key_columns"]]

    # --- Step 2: Join with each parent snapshot ---
    idx = topological_order.index(final_rc)
    parent_rcs = topological_order[:idx]
    joined_df = final_snapshot_df

    for parent in parent_rcs:
        parent_snapshot = diff_snapshots[parent].copy()
        src_cols = dep_metadata[parent]["source_one_check_columns"]
        trg_cols = dep_metadata[parent]["source_two_check_columns"]

        # Select only required columns
        parent_cols_to_select = list(key_columns)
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
        parent_cols_to_select = [c.upper() for c in parent_cols_to_select]
        parent_snapshot_sel = parent_snapshot[parent_cols_to_select]

        # Left join with diff snapshot
        joined_df = joined_df.merge(
            parent_snapshot_sel, on=key_columns, how="left"
        )

        if parent in matched_snapshots:
            match_df = matched_snapshots[parent].copy()
            match_df_sel = match_df[parent_cols_to_select].add_suffix("_right")
            match_df_sel = match_df_sel.rename(
                columns={
                    c + "_right": c for c in key_columns
                }  # don’t suffix key cols
            )

            # Join match snapshot to fill missing values
            joined_df = joined_df.merge(
                match_df_sel, on=key_columns, how="left"
            )

            # Fill nulls in left with right (vectorized coalesce)
            fill_map = {}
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
                    c = c.upper()
                    right_col = f"{c}_right"
                    if right_col in joined_df.columns and c in joined_df.columns:
                        fill_map[c] = right_col

            for c, right_col in fill_map.items():
                joined_df[c] = joined_df[c].fillna(joined_df[right_col])

            # Drop right-hand-side cols
            joined_df = joined_df.drop(
                columns=[c for c in joined_df.columns if c.endswith("_right")],
                errors="ignore",
            )

    # Step 4: Build root cause
    joined_df = build_root_cause(joined_df, dep_metadata, final_rc)

    # Drop helper columns
    columns_to_drop = [
        c
        for c in joined_df.columns
        if c.upper().endswith(
            ("RULE_RUN_ID", "GLOBAL_RUN_ID", "ROW_INSERT_DATE")
        )
        or c in ("RULE_EXEC_NAME", "MISMATCH_COUNT")
    ]
    joined_df = joined_df.drop(columns=columns_to_drop, errors="ignore")

    # Add metadata cols
    final_df = joined_df.copy()
    final_df["ROW_INSERT_BY"] = row_insert_by

    # Step 2: Filter rows where any final RC _SYSFLAG_<col> == 1
    sysflag_cols = []
    for src_col, trg_col in zip(final_src_cols, final_trg_cols):
        suffix = (
            src_col if src_col == trg_col else f"{src_col}_SRC1_{trg_col}_SRC2"
        )
        sysflag_cols.append(f"_SYSFLAG_{suffix}")

    sysflag_cols = [
        c.upper() for c in sysflag_cols if c.upper() in joined_df.columns
    ]
    if sysflag_cols:
        filtered_df = joined_df[
            joined_df[sysflag_cols].eq(1).any(axis=1)
        ].copy()
    else:
        filtered_df = joined_df.copy()

    if final_df is not None and not final_df.empty:
        snf_conn.create_diff_snapshot(
            df=final_df,
            relation_name=target_table,
            global_run_id=global_run_id,
            rule_run_id=rule_run_id,
        )
        logger.info("Attribution results written to %s", target_table)
    return filtered_df
