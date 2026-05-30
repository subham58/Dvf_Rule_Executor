"""
This file is part of the DVF Rule Executor which will create and insert relations into the database.
"""

from typing import Type, Any
from dvf_comparator.config.queries.rule_config import INSERT_RULE_RUN_TEMPLATE
from dvf_comparator.database.factory_conn import get_connection_manager_class
from dvf_comparator.server.internals.logger import log as logger
from dvf_comparator.server.internals.constants import RuleKeys as K
from dvf_comparator.database.snowflake_conn import SnowflakeConnectionManager
from dvf_comparator.server.utils.validation_utils import is_df_empty


def log_rule_run(
    snowflake_conn: SnowflakeConnectionManager,
    rule_name: str,
    rule_exec_name: str,
    status: str,
    diff_snapshot: str,
    matched_snapshot: str,
    global_run_id: str,
    rule_run_id: str,
    row_insert_by: str = "SYSTEM",
) -> None:
    """Log the rule run details to the database."""
    insert_rule_run_sql = INSERT_RULE_RUN_TEMPLATE.format(
        global_run_id=global_run_id,
        rule_run_id=rule_run_id,
        algorithm=rule_name,
        rule_exec_name=rule_exec_name,
        status=status,
        diff_snapshot=diff_snapshot,
        matched_snapshot=matched_snapshot,
        row_insert_by=row_insert_by,
    )
    rule_run_row = snowflake_conn.insert_or_fetch_rows(insert_rule_run_sql)
    return rule_run_row[0] if rule_run_row else "Unknown"


def save_diff_data_to_db(
    diff_data_df: Any,
    matched_data_df: Any,
    rule_name: str,
    rule_config_name: str,
    global_run_id: str,
    rule_run_id: str,
    dvf_snf_creds: dict[str, str],
) -> None:
    """
    Save the difference data to the database
    """
    try:
        diff_snapshot_table = f"SNAPSHOT_DIFF_{rule_config_name.upper()}"
        matched_snapshot_table = f"SNAPSHOT_MATCHED_{rule_config_name.upper()}"

        if is_df_empty(diff_data_df):
            logger.warning("No mismatches found → skipping snapshot.")
            snowflake_cls: Type[SnowflakeConnectionManager] = (
                get_connection_manager_class(K.Miscellaneous.SNOWFLAKE)
            )
            with snowflake_cls(**dvf_snf_creds) as snowflake_conn:
                log_rule_run(
                    global_run_id=global_run_id,
                    rule_run_id=rule_run_id,
                    snowflake_conn=snowflake_conn,
                    rule_name=rule_name,
                    rule_exec_name=rule_config_name,
                    status="No Diff",
                    diff_snapshot="NO_DIFF_DATA",
                    matched_snapshot=matched_snapshot_table,
                    row_insert_by="SYSTEM",
                )

        snowflake_cls: Type[SnowflakeConnectionManager] = (
            get_connection_manager_class(K.Miscellaneous.SNOWFLAKE)
        )
        with snowflake_cls(**dvf_snf_creds) as snowflake_conn:

            is_matched_df = not is_df_empty(matched_data_df)

            # Create snapshot table if it doesn't exist
            snowflake_conn.create_diff_snapshot(
                df=diff_data_df,
                relation_name=diff_snapshot_table,
                global_run_id=global_run_id,
                rule_run_id=rule_run_id,
                dvf_snf_creds=dvf_snf_creds,
            )
            if is_matched_df:
                snowflake_conn.create_diff_snapshot(
                    df=matched_data_df,
                    relation_name=matched_snapshot_table,
                    global_run_id=global_run_id,
                    rule_run_id=rule_run_id,
                    dvf_snf_creds=dvf_snf_creds,
                )

            # Log the rule run
            log_rule_run(
                global_run_id=global_run_id,
                rule_run_id=rule_run_id,
                snowflake_conn=snowflake_conn,
                rule_name=rule_name,
                rule_exec_name=rule_config_name,
                status="Success",
                diff_snapshot=diff_snapshot_table,
                matched_snapshot=matched_snapshot_table if is_matched_df else "NO_MATCHED_DATA",
                row_insert_by="SYSTEM",
            )

    except Exception as e:
        logger.info("[ERROR] Failed to create snapshot table query: %s", e)
        raise
