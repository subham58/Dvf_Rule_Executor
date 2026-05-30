"""
This file is used for algorithm creation
"""

import os
import uuid
import time
from datetime import datetime
from io import BytesIO
from typing import Any, Dict, Optional, List, Type
import duckdb
import xlsxwriter
import pandas as pd
from dotenv import load_dotenv
from snowflake.snowpark import functions as sn_F
from dvf_comparator.notification.email import send_email
from dvf_comparator.database.factory_conn import get_connection_manager_class
from dvf_comparator.database.snowflake_conn import SnowflakeConnectionManager
from dvf_comparator.algo_summary_report.exec_report import exec_report
from dvf_comparator.algo_summary_report.template import print_report
from dvf_comparator.algo_summary_report.log_stage import log_and_record_stage
from dvf_comparator.server.internals.logger import log as logger
from dvf_comparator.server.engine.snowpark_engine import (
    get_intersection_df,
    difference_count,
    get_only_source_count,
)
from dvf_comparator.server.engine.spark_engine import (
    get_py_intersection_df,
    pyspark_difference_count,
    get_pyspark_only_source_count,
)
from dvf_comparator.server.engine.duckdb_engine import (
    write_duckdb_parquet_to_sheet,
)
from dvf_comparator.server.engine.pandas_engine import (
    get_pandas_intersection_df,
    pandas_difference_count,
    get_pandas_only_source_count,
)
from dvf_comparator.server.engine.xlsx_engine import (
    write_summary_data_xlsxwriter,
)
from dvf_comparator.server.utils.algo_utils import (
    validate_columns_in_df,
    str_to_upper_case_list,
    delete_temp_dir,
)
from dvf_comparator.server.utils.validation_utils import (
    validate_rule_config_columns,
)
from dvf_comparator.server.utils.colmapping_utils import (
    fetch_value_equivalence_mappings,
)
from dvf_comparator.server.internals.constants import RuleKeys as K
from dvf_comparator.server.engine.attribution_root_engine import (
    run_attribution_engine,
)
from dvf_comparator.config.queries.rule_run_metadata import (
    INSERT_RULE_RUN_METADATA,
    INSERT_COL_THRESHOLD_METADATA,
)
from dvf_comparator.server.engine.secret_engine import VaultSecretEngine

report = exec_report()
spark_execution_report = report[K.Miscellaneous.SPARK]
snowpark_execution_report = report[K.Miscellaneous.SNOWPARK]
pandas_execution_report = report[K.Miscellaneous.PANDAS]

load_dotenv()


def construct_report_gen(uid: str, rule_name: str, output_dir: str) -> str:
    """
    Saved xlsx to user's cwd
    """
    ts_iso = datetime.now().isoformat(timespec="seconds").replace(":", "-")
    output_dirt = os.path.join(os.getcwd(), output_dir)
    os.makedirs(output_dirt, exist_ok=True)
    report_name = f"report_{rule_name}_{ts_iso}_{uid}.xlsx"
    output_file_path = os.path.join(output_dirt, report_name)
    return output_file_path, report_name


def _generate_excel_report_duckdb(
    summary_data,
    diff_result_path,
    only_src_path,
    only_trg_path,
    source_key_columns,
    target_key_columns,
    source_check_columns,
    target_check_columns,
    diff_columns,
    engine,
    security_type,
    batch_size=90000,
):
    con = duckdb.connect()
    buffer = BytesIO()
    reordered_df = pd.DataFrame()

    with pd.ExcelWriter(buffer, engine=K.Miscellaneous.XLSXWRITER) as writer:
        # --- DifferenceData ---
        t0 = time.time()
        con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{diff_result_path}/*.parquet')"
        )
        total_diff_rows = con.fetchone()[0]
        logger.info(
            "Difference data row count fetched: %d rows in %.2fs.",
            total_diff_rows,
            round(time.time() - t0, 2),
        )
        log_and_record_stage(
            "Difference Data row count fetched",
            round(time.time() - t0, 2),
            engine,
            K.Miscellaneous.DUCKDB,
        )

        if total_diff_rows > 0:
            t1 = time.time()
            reordered_df = write_duckdb_parquet_to_sheet(
                con,
                diff_result_path,
                writer,
                batch_size,
                source_key_columns,
                target_key_columns,
                source_check_columns,
                target_check_columns,
            )
            logger.info(
                "Difference data sheet written in %.2fs.",
                round(time.time() - t1, 2),
            )
            log_and_record_stage(
                "Difference Data Sheet written",
                round(time.time() - t1, 2),
                engine,
                K.Miscellaneous.XLSXWRITER,
            )

        # --- Summary ---
        t2 = time.time()
        summary_counts = write_summary_data_xlsxwriter(
            writer,
            K.Miscellaneous.SUMMARY,
            summary_data,
            reordered_df,
            security_type,
        )
        logger.info(
            "Summary sheet written in %.2fs.", round(time.time() - t2, 2)
        )
        log_and_record_stage(
            "Summary Sheet written",
            round(time.time() - t2, 2),
            engine,
            K.Miscellaneous.XLSXWRITER,
        )
        workbook = writer.book
        workbook.worksheets_objs.insert(0, workbook.worksheets_objs.pop(-1))

    buffer.seek(0)
    logger.info("Excel report generation completed successfully.")
    return buffer.getvalue(), summary_counts


def fetch_spark_df(conn, db_type, query=None):
    """
    Fetch Pyspark Dataframe
    """
    return (
        conn.fetch_pyspark_all()
        if db_type in (K.Miscellaneous.API, K.Miscellaneous.EXCEL)
        else conn.fetch_pyspark_all(query)
    )


def fetch_pandas_df(conn, db_type, query=None):
    """
    Fetch Pandas Dataframe
    """
    return (
        conn.fetch_pandas_all()
        if db_type in (K.Miscellaneous.API, K.Miscellaneous.EXCEL)
        else conn.fetch_pandas_all(query)
    )


def generate_summary_data(
    rule_name: str,
    rule_config_name: str,
    column_thresholds: Dict[str, float],
    exact_match_count: int,
    row_differences_count: int,
    only_src1_df_count: int,
    only_src2_df_count: int,
    current_date: str,
    global_run_id: str,
    rule_run_id: int,
    dvf_snf_creds: Dict[str, str],
    source_key_columns: List[str],
    threshold_breached_counts: int = None,
    threshold: Optional[float] = None,
) -> List[tuple]:
    """
    Generate Summary Dict
    """

    # Calculate percentage of threshold breaches
    now = datetime.now().astimezone().replace(microsecond=0)
    date_of_report_generation = f"{now.isoformat()} ({now.tzname()})"
    total_records_compared = exact_match_count + row_differences_count
    percentage_threshold_breach = (
        round((threshold_breached_counts / total_records_compared) * 100, 2)
        if total_records_compared > 0
        else 0.0
    )

    acceptable_threshold_breach = 3
    validation_check = "PASS"
    if percentage_threshold_breach > acceptable_threshold_breach:
        validation_check = "FAIL"

    if only_src1_df_count > 0 or only_src2_df_count > 0:
        missing_data_check = "Yes"
    else:
        missing_data_check = "No"

    row_insert_by = "SYSTEM"
    logger.info("Store Summary metadata")
    rule_run_metadata = (
        global_run_id,
        rule_run_id,
        rule_name,
        threshold,
        current_date,
        total_records_compared,
        exact_match_count,
        row_differences_count,
        only_src1_df_count,
        only_src2_df_count,
        threshold_breached_counts,
        percentage_threshold_breach,
        acceptable_threshold_breach,
        validation_check,
        row_insert_by,
    )

    col_threshold_metadata = []
    if column_thresholds:
        col_threshold_metadata = [
            (
                global_run_id,
                rule_run_id,
                col,
                val,
                row_insert_by,
            )
            for col, val in column_thresholds.items()
        ]

    snowflake_cls: Type[SnowflakeConnectionManager] = (
        get_connection_manager_class(K.Miscellaneous.SNOWFLAKE)
    )
    with snowflake_cls(**dvf_snf_creds) as snowflake_conn:
        snowflake_conn.insert_or_fetch_rows(
            INSERT_RULE_RUN_METADATA, rule_run_metadata
        )
        if len(col_threshold_metadata) > 0:
            snowflake_conn.insert_or_fetch_rows(
                INSERT_COL_THRESHOLD_METADATA, col_threshold_metadata
            )

    return [
        ("Report Rule", f"{rule_config_name}"),
        ("Primary Key for Match", ",".join(source_key_columns)),
        ("Source One", "Wamco"),
        ("Source Two", "Aladdin"),
        ("Threshold", threshold),
        ("Column Thresholds", column_thresholds),
        ("", ""),  # Empty Row
        ("TimeStamp of Report Generation", date_of_report_generation),
        ("", ""),  # Empty Row
        ("Records Total", total_records_compared),
        ("Records: Matching", exact_match_count),
        ("Records: Mismatch", row_differences_count),
        ("Missing in Source_one", only_src2_df_count),
        ("Missing in Source_two", only_src1_df_count),
        ("Records with Threshold Breach", threshold_breached_counts),
        ("% Records with Threshold Breach", percentage_threshold_breach),
        ("", ""),
        ("Acceptable % Threshold Breach", acceptable_threshold_breach),
        ("Report Status", validation_check),
        ("", ""),  # Empty Row
        ("Notes", ""),
        ("Missing Data", missing_data_check),  # Empty Row
        ("Stale Data Points", "No"),  # Empty Row
    ]


def generate_html_summary(summary_data, summary_counts):
    """
    Generates HTML summary email body using summary_data and precomputed summary_counts.
    """

    # ---------- Header Section ----------
    report_rule = summary_data[0][1]
    primary_key_for_match = summary_data[1][1]
    source_name = summary_data[2][1]
    target_name = summary_data[3][1]
    report_status = summary_data[18][1]
    timestamp_of_report_generation = summary_data[7][1]

    status_color = (
        "#CF2227"
        if str(report_status).strip().upper() == "FAIL"
        else "#006100"
    )

    header_html = f"""
    <h2 style="font-family:Bahnschrift;">Summary Report</h2>
    <table border="1" cellspacing="0" cellpadding="6"
           style="border-collapse:collapse; font-family:Bahnschrift; font-size:13px;">
        <tr>
            <td><b>Report Rule</b></td>
            <td>{report_rule}</td>
            <td colspan="3" style="color:#B3512A;">
                Fail : If all security differences are explainable <br>
                Pass : Otherwise
            </td>
        </tr>
        <tr><td><b>Primary Key for Match</b></td><td colspan="4">{primary_key_for_match}</td></tr>
        <tr><td><b>Source One</b></td><td colspan="4">{source_name}</td></tr>
        <tr><td><b>Source Two</b></td><td colspan="4">{target_name}</td></tr>
        <tr><td><b>Report Status</b></td>
            <td style="color:{status_color}; font-weight:bold;" colspan="4">{report_status}</td>
        </tr>
        <tr><td><b>TimeStamp of Report Generation</b></td><td colspan="4">{timestamp_of_report_generation}</td></tr>
    </table>
    <br>
    """

    # ---------- Asset Class Section ----------
    asset_class_html = ""
    if summary_counts:
        hardcoded_values = [
            "Clean",
            "Missing in Aladdin",
            "Tolerance",
            "Known Error",
            "Unexplained",
            "Total",
        ]

        def display(v):
            """Return blank for 0, else value."""
            return "" if v == 0 else v

        asset_class_html = """
        <h3 style="font-family:Bahnschrift;">Asset Class Summary</h3>
        <table border="1" cellspacing="0" cellpadding="6"
            style="border-collapse:collapse; font-family:Bahnschrift; font-size:13px; text-align:center;">
            <tr>
                <th style="width:120px;"></th>
                <th style="width:100px;"></th>
                <th style="background-color:#D9D9D9;">Total Active Holdings</th>
                <th style="background-color:#FBE2D5;">MV &gt; $5M</th>
                <th style="background-color:#DAF6DE;">MV $5M - $1M</th>
                <th style="background-color:#FBEFFA;">MV &lt; $1M</th>
                <th style="width:1px; background-color:white;"></th>
                <th style="background-color:#D9D9D9;">Total Active Benchmarks</th>
            </tr>
        """

        for asset_class, metrics in summary_counts.items():
            counts = metrics["counts"]

            # filter out rows (skip Clean if all 0s)
            valid_rows = []
            for val in hardcoded_values:
                if val == "Clean" and sum(counts[val].values()) == 0:
                    continue
                valid_rows.append(val)

            if not valid_rows:
                continue

            rowspan = len(valid_rows)
            first_row = True

            for val in valid_rows:
                row = counts[val]
                row_style = (
                    "background-color:#D9D9D9;" if val == "Total" else ""
                )

                asset_class_html += f"<tr style='{row_style}'>"
                if first_row:
                    asset_class_html += f"<td rowspan='{rowspan}' style='background-color:#DAE9F8;'>{asset_class}</td>"
                    first_row = False

                asset_class_html += f"""
                    <td style='{row_style}'>{val}</td>
                    <td style='background-color:#D9D9D9; {row_style}'>{display(row['holdings'])}</td>
                    <td style='background-color:#FBE2D5; {row_style}'>{display(row['mv_high'])}</td>
                    <td style='background-color:#DAF6DE; {row_style}'>{display(row['mv_med'])}</td>
                    <td style='background-color:#FBEFFA; {row_style}'>{display(row['mv_low'])}</td>
                    <td style='width:1px; background-color:white; {row_style}'></td>
                    <td style='background-color:#D9D9D9; {row_style}'>{display(row['benchmarks'])}</td>
                </tr>
                """

            # row gap after each asset class block (smaller now)
            asset_class_html += """
            <tr style="height:4px; background-color:white; border:none;">
                <td colspan="8" style="border:none;"></td>
            </tr>
            """

        asset_class_html += "</table><br>"

    # ---------- Footer Section ----------
    footer_rows = [summary_data[4], summary_data[5]]
    footer_html = """
    <h3 style="font-family:Bahnschrift;">Thresholds</h3>
    <table border="1" cellspacing="0" cellpadding="6"
           style="border-collapse:collapse; font-family:Bahnschrift; font-size:13px;">
        <tr style="background-color:#E8E8E8; font-weight:bold;">
            <td>Attribute Name</td>
            <td>Threshold</td>
        </tr>
    """

    for item in footer_rows:
        if (
            isinstance(item, tuple)
            and len(item) > 1
            and isinstance(item[1], dict)
        ):
            for k, v in item[1].items():
                footer_html += f"""
                <tr>
                    <td>{k}</td>
                    <td>{"" if v == 0 else v}</td>
                </tr>
                """

    footer_html += "</table>"

    # ---------- Combine ----------
    html_body = header_html + asset_class_html + footer_html
    return html_body


def cbc_execution_logic(
    rule_config: Dict[str, Any],
    engine: str,
    output_dir: str,
    rule_config_name: str,
    attribution: bool,
    attribution_mode: str,
    enable_map_columns: bool,
    rule_config_file: str,
    env: str,
    timeframe: str,
    topological_order: List,
    dep_metadata: Dict,
    global_run_id: str,
    rule_run_id: str,
) -> Dict[str, Any]:
    """
    cbc logic
    """
    # Extracting the fields from rule_config
    uid = str(uuid.uuid4())
    current_date = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    now = datetime.now().astimezone().replace(microsecond=0)
    execution_start_date = f"{now.isoformat()} ({now.tzname()})"
    rule_name: str = rule_config[K.ALGORITHM]
    compute_sec_reports = rule_config.get(
        K.Miscellaneous.SECURITY_REPORTS, False
    )
    security_type = rule_config.get(K.Miscellaneous.SECURITY_TYPE, "")
    threshold: float = rule_config[K.GLOBAL_THRESHOLD]
    column_thresholds: Dict[str, float] = rule_config.get(
        K.COLUMN_THRESHOLDS, {}
    )
    col_mappings: List[List[List[str]]] = rule_config.get(
        K.Miscellaneous.COLUMN_MAPPINGS, []
    )

    source_check_columns: str = rule_config[K.SourceOne.DATA][
        K.Miscellaneous.COLUMNS
    ][K.SourceOne.CHECK_COLUMNS]
    source_key_columns: str = rule_config[K.SourceOne.DATA][
        K.Miscellaneous.COLUMNS
    ][K.SourceOne.KEY_COLUMNS]
    source_additional_columns: str = (
        rule_config.get(K.SourceOne.DATA, {})
        .get(K.Miscellaneous.COLUMNS, {})
        .get(K.SourceOne.ADDITIONAL_COLUMNS, "")
    )
    source1_sql: Optional[str] = (
        rule_config.get(K.SourceOne.DATA, {})
        .get(K.SourceOne.CONNECTION, {})
        .get(K.SourceOne.SQL)
    )

    target_check_columns: str = rule_config[K.SourceTwo.DATA][
        K.Miscellaneous.COLUMNS
    ][K.SourceTwo.CHECK_COLUMNS]
    target_key_columns: str = rule_config[K.SourceTwo.DATA][
        K.Miscellaneous.COLUMNS
    ][K.SourceTwo.KEY_COLUMNS]
    target_additional_columns: str = (
        rule_config.get(K.SourceTwo.DATA, {})
        .get(K.Miscellaneous.COLUMNS, {})
        .get(K.SourceTwo.ADDITIONAL_COLUMNS, "")
    )
    source2_sql: Optional[str] = (
        rule_config.get(K.SourceTwo.DATA, {})
        .get(K.SourceTwo.CONNECTION, {})
        .get(K.SourceTwo.SQL)
    )

    recipients: List[str] = rule_config[K.Notification.DETAILS][
        K.Notification.RECIPIENTS
    ]

    src1_db: str = rule_config[K.SourceOne.DATA][K.SourceOne.CONNECTION][
        K.SourceOne.DB_TYPE
    ]
    src2_db: str = rule_config[K.SourceTwo.DATA][K.SourceTwo.CONNECTION][
        K.SourceTwo.DB_TYPE
    ]

    smtp_server = rule_config[K.Email.CONFIG][K.Email.SMTP_SERVER]
    smtp_port = rule_config[K.Email.CONFIG][K.Email.SMTP_PORT]
    from_address = rule_config[K.Email.CONFIG][K.Email.FROM_ADDRESS]
    dvf_vault_snf_secret_path = os.getenv("DVF_SNF_SECRET_PATH", "")

    result_dict = {
        "cell_diff_count": "",
        "only_src_count": 0,
        "only_trg_count": 0,
        "row_diff_count": "",
        "rule_name": rule_name,
        "source_check_columns": source_check_columns,
        "source_key_columns": source_key_columns,
        "target_check_columns": target_check_columns,
        "target_key_columns": target_key_columns,
        "threshold": threshold,
        "algorithm": "cbc",
    }

    target_check_columns = str_to_upper_case_list(target_check_columns)
    source_check_columns = str_to_upper_case_list(source_check_columns)
    source_key_columns = str_to_upper_case_list(source_key_columns)
    target_key_columns = str_to_upper_case_list(target_key_columns)
    source_additional_columns = str_to_upper_case_list(
        source_additional_columns
    )
    target_additional_columns = str_to_upper_case_list(
        target_additional_columns
    )

    logger.info(
        "Validating rule config columns for Rule Config: %s", rule_config_name
    )
    validate_rule_config_columns(
        source_key_columns=source_key_columns,
        source_check_columns=source_check_columns,
        target_key_columns=target_key_columns,
        target_check_columns=target_check_columns,
        source_additional_columns=source_additional_columns,
        target_additional_columns=target_additional_columns,
    )

    source_columns = source_check_columns + source_key_columns
    target_columns = target_check_columns + target_key_columns

    src1_cls = get_connection_manager_class(src1_db)
    src2_cls = get_connection_manager_class(src2_db)

    # formatting secrets for source connections
    src_one_connection_dict: Dict[str, str] = (
        rule_config.get(K.SourceOne.DATA, {})
        .get(K.SourceOne.CONNECTION, {})
        .get(K.SourceOne.VALUES, {})
    )
    src_two_connection_dict: Dict[str, str] = (
        rule_config.get(K.SourceTwo.DATA, {})
        .get(K.SourceTwo.CONNECTION, {})
        .get(K.SourceTwo.VALUES, {})
    )

    vault_engine = VaultSecretEngine()
    src1_secret_path = src_one_connection_dict.get("secret_path")
    src2_secret_path = src_two_connection_dict.get("secret_path")
    if src1_secret_path:
        src1_secrets: Dict[str, str] = vault_engine.get_secret(
            src1_secret_path
        )
        src_one_connection_dict.update(src1_secrets)

    if src2_secret_path:
        src2_secrets: Dict[str, str] = vault_engine.get_secret(
            src2_secret_path
        )
        src_two_connection_dict.update(src2_secrets)

    dvf_snf_creds: Dict[str, str] = vault_engine.get_secret(
        dvf_vault_snf_secret_path
    )

    value_equi_mappings = None
    if enable_map_columns and col_mappings:
        value_equi_mappings = fetch_value_equivalence_mappings(
            dvf_snf_creds=dvf_snf_creds,
            col_mappings=col_mappings,
        )
    else:
        col_mappings = None

    # connect to Snowflake for snowpark session
    with src1_cls(**src_one_connection_dict) as src_conn1:
        with src2_cls(**src_two_connection_dict) as src_conn2:
            if engine == K.Miscellaneous.SNOWPARK:
                src1_ok = (
                    hasattr(src_conn1, "try_create_snowpark")
                    and src_conn1.try_create_snowpark()
                )
                src2_ok = (
                    hasattr(src_conn2, "try_create_snowpark")
                    and src_conn2.try_create_snowpark()
                )
                if src1_ok and src2_ok:
                    # Both Snowpark sessions are fine
                    src1_session = src_conn1.get_session()
                    src2_session = src_conn2.get_session()
                    logger.info(
                        "Snowpark sessions for src1 and src2 are created successfully"
                    )
                    t0 = time.time()
                    df1 = src1_session.sql(source1_sql)
                    logger.info(
                        "Source_one data fetched in %.2fs.",
                        round(time.time() - t0, 2),
                    )
                    log_and_record_stage(
                        "Source_one fetch",
                        round(time.time() - t0, 2),
                        K.Miscellaneous.SNOWPARK,
                        K.Miscellaneous.SNOWPARK,
                    )
                    t1 = time.time()
                    df2 = src2_session.sql(source2_sql)
                    logger.info(
                        "Source_two data fetched in %.2fs.",
                        round(time.time() - t1, 2),
                    )
                    log_and_record_stage(
                        "Source_two fetch",
                        round(time.time() - t1, 2),
                        K.Miscellaneous.SNOWPARK,
                        K.Miscellaneous.SNOWPARK,
                    )

                    df1_count = df1.count()
                    df2_count = df2.count()
                    t2 = time.time()
                    df_column_validation = validate_columns_in_df(
                        df1,
                        df2,
                        source_columns,
                        target_columns,
                        source_key_columns,
                        target_key_columns,
                    )
                    if df_column_validation is not True:
                        logger.info(df_column_validation)
                        return result_dict
                    log_and_record_stage(
                        "Column validation",
                        round(time.time() - t2, 2),
                        K.Miscellaneous.SNOWPARK,
                        K.Miscellaneous.SNOWPARK,
                    )

                    t3 = time.time()
                    result_df, join_condition, df1, df2 = get_intersection_df(
                        df1,
                        df2,
                        source_key_columns,
                        source_check_columns,
                        target_key_columns,
                        target_check_columns,
                        source_additional_columns,
                        target_additional_columns,
                    )
                    log_and_record_stage(
                        "Intersection join",
                        round(time.time() - t3, 2),
                        K.Miscellaneous.SNOWPARK,
                        K.Miscellaneous.SNOWPARK,
                    )

                    t4 = time.time()
                    (
                        exact_match_count,
                        diff_columns,
                        mismatch_row_count,
                        diff_data_df,
                        threshold_breach_counts,
                    ) = difference_count(
                        snowpark_df=result_df,
                        source_check_columns=source_check_columns,
                        threshold=threshold,
                        target_check_columns=target_check_columns,
                        column_thresholds=column_thresholds,
                        rule_name=rule_name,
                        rule_config_name=rule_config_name,
                        global_run_id=global_run_id,
                        rule_run_id=rule_run_id,
                        dvf_snf_creds=dvf_snf_creds,
                        col_mappings=col_mappings,
                        value_equivalence_mappings=value_equi_mappings,
                        compute_sec_reports=compute_sec_reports,
                    )
                    logger.info(
                        "Snowpark difference count: (in %.2fs)",
                        round(time.time() - t4, 2),
                    )
                    log_and_record_stage(
                        "Snowpark difference count",
                        round(time.time() - t4, 2),
                        K.Miscellaneous.SNOWPARK,
                        K.Miscellaneous.SNOWPARK,
                    )

                    t5 = time.time()
                    (
                        diff_result_data,
                        only_src_data,
                        only_trg_data,
                        only_src1_df_count,
                        only_src2_df_count,
                    ) = get_only_source_count(
                        df1,
                        df2,
                        source_key_columns,
                        target_key_columns,
                        join_condition,
                        diff_data_df,
                        uid,
                        output_dir,
                    )
                    logger.info(
                        "Data Only Source computed in %.2fs.",
                        round(time.time() - t5, 2),
                    )
                    log_and_record_stage(
                        "Data Only Source",
                        round(time.time() - t5, 2),
                        K.Miscellaneous.SNOWPARK,
                        K.Miscellaneous.SNOWPARK,
                    )

                    status_counts_df = diff_data_df.select(
                        sn_F.sum(
                            sn_F.when(
                                sn_F.col("COMPARISON_STATUS")
                                == "Missing in Wamco",
                                1,
                            ).otherwise(0)
                        ).alias("only_src1_df_count"),
                        sn_F.sum(
                            sn_F.when(
                                sn_F.col("COMPARISON_STATUS")
                                == "Missing in Aladdin",
                                1,
                            ).otherwise(0)
                        ).alias("only_src2_df_count"),
                    )
                    row = status_counts_df.first()
                    only_src1_df_count = int(row["ONLY_SRC1_DF_COUNT"])
                    only_src2_df_count = int(row["ONLY_SRC2_DF_COUNT"])

                    t6 = time.time()
                    summary_data = generate_summary_data(
                        rule_name=rule_name,
                        rule_config_name=rule_config_name,
                        threshold=threshold,
                        column_thresholds=column_thresholds,
                        exact_match_count=exact_match_count,
                        row_differences_count=mismatch_row_count,
                        only_src1_df_count=only_src1_df_count,
                        only_src2_df_count=only_src2_df_count,
                        threshold_breached_counts=threshold_breach_counts,
                        current_date=current_date,
                        global_run_id=global_run_id,
                        rule_run_id=rule_run_id,
                        dvf_snf_creds=dvf_snf_creds,
                        source_key_columns=source_key_columns,
                    )
                    logger.info(
                        "Summary Data generated in %.2fs.",
                        round(time.time() - t6, 2),
                    )
                    log_and_record_stage(
                        "Summary Data Generated in",
                        round(time.time() - t6, 2),
                        K.Miscellaneous.SNOWPARK,
                        K.Miscellaneous.PYTHON,
                    )

                    logger.info("Run attribution Engine")
                    attr_file_key = None
                    attr_excel_data = None
                    if attribution:
                        if len(dep_metadata) == 1 and not list(
                            dep_metadata.values()
                        )[0].get("depends_on"):
                            logger.info(
                                "Skipping attribution engine: only one rule config provided with no dependencies."
                            )
                        else:
                            attr_time = time.time()
                            attr_excel_data = run_attribution_engine(
                                topological_order=topological_order,
                                dep_metadata=dep_metadata,
                                uid=uid,
                                output_dir=output_dir,
                                attribution_mode=attribution_mode,
                                timeframe=timeframe,
                                attribution_rule_config=rule_config_name,
                                yml_source=rule_config_file,
                                env=env,
                                dvf_snf_creds=dvf_snf_creds,
                                global_run_id=global_run_id,
                                rule_run_id=rule_run_id,
                                summary_data=summary_data,
                                engine=engine,
                            )
                            if attr_excel_data is not None:
                                output_file_path, report_name = (
                                    construct_report_gen(
                                        uid=uid,
                                        rule_name=f"{rule_config_name}_attribution_engine",
                                        output_dir=output_dir,
                                    )
                                )
                                with open(output_file_path, "wb") as f:
                                    f.write(attr_excel_data)
                                attr_file_key = report_name
                                log_and_record_stage(
                                    "Attribution computed in",
                                    round(time.time() - attr_time, 2),
                                    K.Miscellaneous.SNOWPARK,
                                    K.Miscellaneous.SNOWPARK,
                                )
                            else:
                                logger.info(
                                    "Skipping attribution due to unavailability"
                                    "of one of the snapshot dataframe"
                                )
                    else:
                        logger.info(
                            "Skipping attribution as attribution is set to: %s",
                            attribution,
                        )
                    # Summary data (key-value pairs)

                    excel_data, summary_counts = _generate_excel_report_duckdb(
                        summary_data,
                        diff_result_data,
                        only_src_data,
                        only_trg_data,
                        source_key_columns,
                        target_key_columns,
                        source_check_columns,
                        target_check_columns,
                        diff_columns,
                        K.Miscellaneous.SNOWPARK,
                        security_type,
                    )

                    output_file_path, report_name = construct_report_gen(
                        uid=uid,
                        rule_name=f"{rule_config_name}_{rule_name}",
                        output_dir=output_dir,
                    )
                    with open(output_file_path, "wb") as f:
                        f.write(excel_data)
                    file_key = report_name

                    html_body = generate_html_summary(
                        summary_data=summary_data,
                        summary_counts=summary_counts,
                    )

                    attachments = [{"data": excel_data, "filename": file_key}]
                    if attr_excel_data and attr_file_key:
                        attachments.append(
                            {
                                "data": attr_excel_data,
                                "filename": attr_file_key,
                            }
                        )

                    validation_check_val = next(
                        (
                            ("✅ " + str(value).upper())
                            if str(value).strip().upper() == "PASS"
                            else ("❌ " + str(value).upper())
                        )
                        for key, value in summary_data
                        if key == "Report Status"
                    )
                    mail_subject = (
                        f"DV Report - {rule_name} - "
                        f"{rule_config_name} - "
                        f"{env} - "
                        f"{execution_start_date} - "
                        f"{validation_check_val}"
                    )

                    send_status = send_email(
                        subject=mail_subject,
                        body=html_body,
                        recipients=recipients,
                        attachments=attachments,
                        email_smtp_server=smtp_server,
                        email_smtp_port=smtp_port,
                        email_from_address=from_address,
                    )
                    snowpark_execution_report[K.Miscellaneous.DATASET_SUMMARY][
                        K.Miscellaneous.TOTAL_ROWS_SOURCE_ONE
                    ] = df1_count
                    snowpark_execution_report[K.Miscellaneous.DATASET_SUMMARY][
                        K.Miscellaneous.TOTAL_ROWS_SOURCE_TWO
                    ] = df2_count
                    snowpark_execution_report[K.Miscellaneous.DATASET_SUMMARY][
                        K.Miscellaneous.COMMON_ROWS
                    ] = exact_match_count
                    snowpark_execution_report[K.Miscellaneous.DATASET_SUMMARY][
                        K.Miscellaneous.DIFF_ROWS
                    ] = mismatch_row_count
                    snowpark_execution_report[K.Miscellaneous.DATASET_SUMMARY][
                        K.Miscellaneous.ONLY_SRC1
                    ] = only_src1_df_count
                    snowpark_execution_report[K.Miscellaneous.DATASET_SUMMARY][
                        K.Miscellaneous.ONLY_SRC2
                    ] = only_src2_df_count
                    snowpark_execution_report[K.Miscellaneous.DATASET_SUMMARY][
                        K.Miscellaneous.EMAIL_STATUS
                    ] = send_status
                    print_report(snowpark_execution_report)
                    delete_temp_dir(output_dir=output_dir)
                    snowpark_execution_report["stages"].clear()
                    return result_dict
            elif engine == K.Miscellaneous.SPARK:
                logger.info("Using PySpark for data processing.")
                src_conn1.create_pyspark()
                src_conn2.create_pyspark()

                t0 = time.time()
                df1 = fetch_spark_df(src_conn1, src1_db, source1_sql)
                df1 = df1.toDF(*[c.upper() for c in df1.columns])
                df1_count = df1.count()
                logger.info(
                    "Source_one fetched in %.2fs.",
                    round(time.time() - t0, 2),
                )
                log_and_record_stage(
                    "Source_one fetched in",
                    round(time.time() - t0, 2),
                    K.Miscellaneous.SPARK,
                    K.Miscellaneous.SPARK,
                )
                t1 = time.time()
                df2 = fetch_spark_df(src_conn2, src2_db, source2_sql)
                df2 = df2.toDF(*[c.upper() for c in df2.columns])
                df2_count = df2.count()

                logger.info(
                    "Source_two fetched in %.2fs.",
                    round(time.time() - t1, 2),
                )
                log_and_record_stage(
                    "Source_two fetched in",
                    round(time.time() - t1, 2),
                    K.Miscellaneous.SPARK,
                    K.Miscellaneous.SPARK,
                )

                t2 = time.time()
                df_column_validation = validate_columns_in_df(
                    df1,
                    df2,
                    source_columns,
                    target_columns,
                    source_key_columns,
                    target_key_columns,
                )
                if df_column_validation is not True:
                    return result_dict
                logger.info(
                    "Column validation completed in %.2fs.",
                    round(time.time() - t2, 2),
                )
                log_and_record_stage(
                    "Column validation completed in",
                    round(time.time() - t2, 2),
                    K.Miscellaneous.SPARK,
                    K.Miscellaneous.SPARK,
                )

                t3 = time.time()
                result_df, join_condition, df1, df2 = get_py_intersection_df(
                    df1,
                    df2,
                    source_key_columns,
                    source_check_columns,
                    target_key_columns,
                    target_check_columns,
                    source_additional_columns,
                    target_additional_columns,
                )
                logger.info(
                    "Intersection join completed in %.2fs.",
                    round(time.time() - t3, 2),
                )
                log_and_record_stage(
                    "Intersection join completed in",
                    round(time.time() - t3, 2),
                    K.Miscellaneous.SPARK,
                    K.Miscellaneous.SPARK,
                )

                t4 = time.time()
                (
                    exact_match_count,
                    row_differences_count,
                    diff_columns,
                    diff_data_df,
                    threshold_breach_counts,
                ) = pyspark_difference_count(
                    pyspark_df=result_df,
                    source_check_columns=source_check_columns,
                    threshold=threshold,
                    target_check_columns=target_check_columns,
                    column_thresholds=column_thresholds,
                    rule_name=rule_name,
                    rule_config_name=rule_config_name,
                    global_run_id=global_run_id,
                    rule_run_id=rule_run_id,
                    dvf_snf_creds=dvf_snf_creds,
                    col_mappings=col_mappings,
                    value_equivalence_mappings=value_equi_mappings,
                    compute_sec_reports=compute_sec_reports,
                )

                logger.info(
                    "Pyspark difference count: (in %.2fs)",
                    round(time.time() - t4, 2),
                )
                log_and_record_stage(
                    "Pyspark difference count",
                    round(time.time() - t4, 2),
                    K.Miscellaneous.SPARK,
                    K.Miscellaneous.SPARK,
                )

                t5 = time.time()
                (
                    diff_result_data,
                    only_src_data,
                    only_trg_data,
                    only_src1_df_count,
                    only_src2_df_count,
                ) = get_pyspark_only_source_count(
                    df1,
                    df2,
                    join_condition,
                    diff_data_df,
                    uid,
                    output_dir,
                )
                logger.info(
                    "Data Only Source computed in %.2fs.",
                    round(time.time() - t5, 2),
                )
                log_and_record_stage(
                    "Data Only Source computed in",
                    round(time.time() - t5, 2),
                    K.Miscellaneous.SPARK,
                    K.Miscellaneous.SPARK,
                )

                # Summary data (key-value pairs)
                t7 = time.time()
                summary_data = generate_summary_data(
                    rule_name=rule_name,
                    rule_config_name=rule_config_name,
                    threshold=threshold,
                    column_thresholds=column_thresholds,
                    exact_match_count=exact_match_count,
                    row_differences_count=row_differences_count,
                    only_src1_df_count=only_src1_df_count,
                    only_src2_df_count=only_src2_df_count,
                    threshold_breached_counts=threshold_breach_counts,
                    current_date=current_date,
                    global_run_id=global_run_id,
                    rule_run_id=rule_run_id,
                    dvf_snf_creds=dvf_snf_creds,
                    source_key_columns=source_key_columns,
                )
                logger.info(
                    "Summary Data generated in %.2fs.",
                    round(time.time() - t7, 2),
                )
                log_and_record_stage(
                    "Summary Data generated in",
                    round(time.time() - t7, 2),
                    K.Miscellaneous.SPARK,
                    K.Miscellaneous.PYTHON,
                )

                logger.info("Run attribution Engine")
                attr_file_key = None
                attr_excel_data = None
                if attribution:
                    if len(dep_metadata) == 1 and not list(
                        dep_metadata.values()
                    )[0].get("depends_on"):
                        logger.info(
                            "Skipping attribution engine: only one "
                            "rule config provided with no dependencies."
                        )
                    else:
                        attr_time = time.time()
                        attr_excel_data = run_attribution_engine(
                            topological_order=topological_order,
                            dep_metadata=dep_metadata,
                            uid=uid,
                            output_dir=output_dir,
                            attribution_mode=attribution_mode,
                            timeframe=timeframe,
                            attribution_rule_config=rule_config_name,
                            yml_source=rule_config_file,
                            env=env,
                            dvf_snf_creds=dvf_snf_creds,
                            global_run_id=global_run_id,
                            rule_run_id=rule_run_id,
                            summary_data=summary_data,
                            engine=engine,
                        )
                        if attr_excel_data is not None:
                            output_file_path, report_name = (
                                construct_report_gen(
                                    uid=uid,
                                    rule_name=f"{rule_config_name}_attribution_engine",
                                    output_dir=output_dir,
                                )
                            )
                            with open(output_file_path, "wb") as f:
                                f.write(attr_excel_data)
                            attr_file_key = report_name
                            log_and_record_stage(
                                "Attribution computed in",
                                round(time.time() - attr_time, 2),
                                K.Miscellaneous.SPARK,
                                K.Miscellaneous.SPARK,
                            )
                        else:
                            logger.info(
                                "Skipping attribution due to unavailability"
                                "of one of the snapshot df"
                            )
                else:
                    logger.info(
                        "Skipping attribution as attribution is set to: %s",
                        attribution,
                    )

                t6 = time.time()
                # row_differences_count = get_parquet_row_count(diff_result_data)
                logger.info(
                    "row differences count: %s (in %.2fs)",
                    row_differences_count,
                    round(time.time() - t6, 2),
                )
                log_and_record_stage(
                    "row differences count in",
                    round(time.time() - t6, 2),
                    K.Miscellaneous.SPARK,
                    K.Miscellaneous.SPARK,
                )

                excel_data, summary_counts = _generate_excel_report_duckdb(
                    summary_data,
                    diff_result_data,
                    only_src_data,
                    only_trg_data,
                    source_key_columns,
                    target_key_columns,
                    source_check_columns,
                    target_check_columns,
                    diff_columns,
                    K.Miscellaneous.SPARK,
                    security_type,
                )
                output_file_path, report_name = construct_report_gen(
                    uid=uid,
                    rule_name=f"{rule_config_name}_{rule_name}",
                    output_dir=output_dir,
                )
                with open(output_file_path, "wb") as f:
                    f.write(excel_data)
                file_key = report_name
                html_body = generate_html_summary(
                    summary_data=summary_data,
                    summary_counts=summary_counts,
                )

                attachments = [{"data": excel_data, "filename": file_key}]
                if attr_excel_data and attr_file_key:
                    attachments.append(
                        {"data": attr_excel_data, "filename": attr_file_key}
                    )
                validation_check_val = next(
                    (
                        ("✅ " + str(value).upper())
                        if str(value).strip().upper() == "PASS"
                        else ("❌ " + str(value).upper())
                    )
                    for key, value in summary_data
                    if key == "Report Status"
                )
                mail_subject = (
                    f"DV Report - {rule_name} - "
                    f"{rule_config_name} - "
                    f"{env} - "
                    f"{execution_start_date} - "
                    f"{validation_check_val}"
                )

                send_status = send_email(
                    subject=mail_subject,
                    body=html_body,
                    recipients=recipients,
                    attachments=attachments,
                    email_smtp_server=smtp_server,
                    email_smtp_port=smtp_port,
                    email_from_address=from_address,
                )
                logger.info("Create execution report")
                spark_execution_report[K.Miscellaneous.DATASET_SUMMARY][
                    K.Miscellaneous.TOTAL_ROWS_SOURCE_ONE
                ] = df1_count
                spark_execution_report[K.Miscellaneous.DATASET_SUMMARY][
                    K.Miscellaneous.TOTAL_ROWS_SOURCE_TWO
                ] = df2_count
                spark_execution_report[K.Miscellaneous.DATASET_SUMMARY][
                    K.Miscellaneous.COMMON_ROWS
                ] = exact_match_count
                spark_execution_report[K.Miscellaneous.DATASET_SUMMARY][
                    K.Miscellaneous.DIFF_ROWS
                ] = row_differences_count
                spark_execution_report[K.Miscellaneous.DATASET_SUMMARY][
                    K.Miscellaneous.ONLY_SRC1
                ] = only_src1_df_count
                spark_execution_report[K.Miscellaneous.DATASET_SUMMARY][
                    K.Miscellaneous.ONLY_SRC2
                ] = only_src2_df_count
                spark_execution_report[K.Miscellaneous.DATASET_SUMMARY][
                    K.Miscellaneous.EMAIL_STATUS
                ] = send_status
                print_report(spark_execution_report)
                delete_temp_dir(output_dir=output_dir)
                spark_execution_report["stages"].clear()
            elif engine == K.Miscellaneous.PANDAS:
                logger.info("Engine used: Pandas")
                t0 = time.time()
                df1 = fetch_pandas_df(src_conn1, src1_db, source1_sql)
                df1.columns = [col.upper() for col in df1.columns]
                df1_count = df1.shape[0]
                logger.info(
                    "Source_one fetched in %.2fs.",
                    round(time.time() - t0, 2),
                )
                log_and_record_stage(
                    "Source_one fetched in",
                    round(time.time() - t0, 2),
                    K.Miscellaneous.PANDAS,
                    K.Miscellaneous.PANDAS,
                )

                t1 = time.time()
                df2 = fetch_pandas_df(src_conn2, src2_db, source2_sql)
                df2.columns = [col.upper() for col in df2.columns]

                df2_count = df2.shape[0]
                logger.info(
                    "Source_two fetched in %.2fs.",
                    round(time.time() - t1, 2),
                )
                log_and_record_stage(
                    "Source_two fetched in",
                    round(time.time() - t1, 2),
                    K.Miscellaneous.PANDAS,
                    K.Miscellaneous.PANDAS,
                )

                t2 = time.time()
                df_column_validation = validate_columns_in_df(
                    df1,
                    df2,
                    source_columns,
                    target_columns,
                    source_key_columns,
                    target_key_columns,
                )
                if df_column_validation is not True:
                    return result_dict
                logger.info(
                    "Column validation completed in %.2fs.",
                    round(time.time() - t2, 2),
                )
                log_and_record_stage(
                    "Column validation completed in",
                    round(time.time() - t2, 2),
                    K.Miscellaneous.PANDAS,
                    K.Miscellaneous.PANDAS,
                )

                t3 = time.time()
                result_df, df1, df2 = get_pandas_intersection_df(
                    df1,
                    df2,
                    source_key_columns,
                    source_check_columns,
                    target_key_columns,
                    target_check_columns,
                    source_additional_columns,
                    target_additional_columns,
                )
                logger.info(
                    "Intersection join completed in %.2fs.",
                    round(time.time() - t3, 2),
                )
                log_and_record_stage(
                    "Intersection join completed in",
                    round(time.time() - t3, 2),
                    K.Miscellaneous.PANDAS,
                    K.Miscellaneous.PANDAS,
                )

                t4 = time.time()
                (
                    exact_match_count,
                    row_differences_count,
                    diff_columns,
                    diff_data_df,
                    threshold_breach_counts,
                ) = pandas_difference_count(
                    df=result_df,
                    source_check_columns=source_check_columns,
                    threshold=threshold,
                    target_check_columns=target_check_columns,
                    rule_name=rule_name,
                    rule_config_name=rule_config_name,
                    column_thresholds=column_thresholds,
                    global_run_id=global_run_id,
                    rule_run_id=rule_run_id,
                    dvf_snf_creds=dvf_snf_creds,
                    col_mappings=col_mappings,
                    value_equivalence_mappings=value_equi_mappings,
                    compute_sec_reports=compute_sec_reports,
                )

                logger.info(
                    "Pandas difference count: (in %.2fs)",
                    round(time.time() - t4, 2),
                )
                log_and_record_stage(
                    "Pandas difference count",
                    round(time.time() - t4, 2),
                    K.Miscellaneous.PANDAS,
                    K.Miscellaneous.PANDAS,
                )

                t5 = time.time()
                (
                    diff_result_data,
                    only_src_data,
                    only_trg_data,
                    only_src1_df_count,
                    only_src2_df_count,
                ) = get_pandas_only_source_count(
                    df1,
                    df2,
                    source_key_columns,
                    target_key_columns,
                    diff_data_df,
                    uid,
                    output_dir,
                )
                logger.info(
                    "Data Only Source computed in %.2fs.",
                    round(time.time() - t5, 2),
                )
                log_and_record_stage(
                    "Data Only Source computed in",
                    round(time.time() - t5, 2),
                    K.Miscellaneous.PANDAS,
                    K.Miscellaneous.PANDAS,
                )

                # file_key = report_name
                status_counts = diff_data_df[
                    "COMPARISON_STATUS"
                ].value_counts()
                only_src1_df_count += int(
                    status_counts.get("Missing in Wamco", 0)
                )
                only_src2_df_count += int(
                    status_counts.get("Missing in Aladdin", 0)
                )

                t6 = time.time()
                summary_data = generate_summary_data(
                    rule_name=rule_name,
                    rule_config_name=rule_config_name,
                    threshold=threshold,
                    column_thresholds=column_thresholds,
                    exact_match_count=exact_match_count,
                    row_differences_count=row_differences_count,
                    only_src1_df_count=only_src1_df_count,
                    only_src2_df_count=only_src2_df_count,
                    threshold_breached_counts=threshold_breach_counts,
                    current_date=current_date,
                    global_run_id=global_run_id,
                    rule_run_id=rule_run_id,
                    dvf_snf_creds=dvf_snf_creds,
                    source_key_columns=source_key_columns,
                )
                logger.info(
                    "Summary Data generated in %.2fs.",
                    round(time.time() - t6, 2),
                )
                log_and_record_stage(
                    "Summary Data Generated in",
                    round(time.time() - t6, 2),
                    K.Miscellaneous.PANDAS,
                    K.Miscellaneous.PYTHON,
                )

                logger.info("Run attribution Engine")
                attr_file_key = None
                attr_excel_data = None
                if attribution:
                    if len(dep_metadata) == 1 and not list(
                        dep_metadata.values()
                    )[0].get("depends_on"):
                        logger.info(
                            "Skipping attribution engine: "
                            "only one rule config provided with no dependencies."
                        )
                    else:
                        attr_time = time.time()
                        attr_excel_data = run_attribution_engine(
                            topological_order=topological_order,
                            dep_metadata=dep_metadata,
                            uid=uid,
                            output_dir=output_dir,
                            attribution_mode=attribution_mode,
                            timeframe=timeframe,
                            attribution_rule_config=rule_config_name,
                            yml_source=rule_config_file,
                            env=env,
                            dvf_snf_creds=dvf_snf_creds,
                            global_run_id=global_run_id,
                            rule_run_id=rule_run_id,
                            summary_data=summary_data,
                            engine=engine,
                        )
                        if attr_excel_data is not None:
                            output_file_path, report_name = (
                                construct_report_gen(
                                    uid=uid,
                                    rule_name=f"{rule_config_name}_attribution_engine",
                                    output_dir=output_dir,
                                )
                            )
                            with open(output_file_path, "wb") as f:
                                f.write(attr_excel_data)
                            attr_file_key = report_name
                            log_and_record_stage(
                                "Attribution computed in",
                                round(time.time() - attr_time, 2),
                                K.Miscellaneous.PANDAS,
                                K.Miscellaneous.PANDAS,
                            )
                        else:
                            logger.info(
                                "Skipping attribution due to unavailability"
                                " of one of the snapshot df"
                            )
                else:
                    logger.info(
                        "Skipping attribution as attribution is set to: %s",
                        attribution,
                    )

                excel_data, summary_counts = _generate_excel_report_duckdb(
                    summary_data,
                    diff_result_data,
                    only_src_data,
                    only_trg_data,
                    source_key_columns,
                    target_key_columns,
                    source_check_columns,
                    target_check_columns,
                    diff_columns,
                    K.Miscellaneous.PANDAS,
                    security_type,
                )

                output_file_path, report_name = construct_report_gen(
                    uid=uid,
                    rule_name=f"{rule_config_name}_{rule_name}",
                    output_dir=output_dir,
                )
                with open(output_file_path, "wb") as f:
                    f.write(excel_data)
                file_key = report_name

                html_body = generate_html_summary(
                    summary_data=summary_data,
                    summary_counts=summary_counts,
                )
                attachments = [{"data": excel_data, "filename": file_key}]
                if attr_excel_data and attr_file_key:
                    attachments.append(
                        {"data": attr_excel_data, "filename": attr_file_key}
                    )
                validation_check_val = next(
                    (
                        ("✅ " + str(value).upper())
                        if str(value).strip().upper() == "PASS"
                        else ("❌ " + str(value).upper())
                    )
                    for key, value in summary_data
                    if key == "Report Status"
                )
                mail_subject = (
                    f"DV Report - "
                    f"{rule_config_name} - "
                    f"{env} - "
                    f"{execution_start_date} - "
                    f"{validation_check_val}"
                )

                send_status = send_email(
                    subject=mail_subject,
                    body=html_body,
                    recipients=recipients,
                    attachments=attachments,
                    email_smtp_server=smtp_server,
                    email_smtp_port=smtp_port,
                    email_from_address=from_address,
                )
                pandas_execution_report[K.Miscellaneous.DATASET_SUMMARY][
                    K.Miscellaneous.TOTAL_ROWS_SOURCE_ONE
                ] = df1_count
                pandas_execution_report[K.Miscellaneous.DATASET_SUMMARY][
                    K.Miscellaneous.TOTAL_ROWS_SOURCE_TWO
                ] = df2_count
                pandas_execution_report[K.Miscellaneous.DATASET_SUMMARY][
                    K.Miscellaneous.COMMON_ROWS
                ] = exact_match_count
                pandas_execution_report[K.Miscellaneous.DATASET_SUMMARY][
                    K.Miscellaneous.DIFF_ROWS
                ] = row_differences_count
                pandas_execution_report[K.Miscellaneous.DATASET_SUMMARY][
                    K.Miscellaneous.ONLY_SRC1
                ] = only_src1_df_count
                pandas_execution_report[K.Miscellaneous.DATASET_SUMMARY][
                    K.Miscellaneous.ONLY_SRC2
                ] = only_src2_df_count
                pandas_execution_report[K.Miscellaneous.DATASET_SUMMARY][
                    K.Miscellaneous.EMAIL_STATUS
                ] = send_status
                print_report(pandas_execution_report)
                delete_temp_dir(output_dir=output_dir)
                pandas_execution_report["stages"].clear()
        return result_dict


def rule_execution(
    rule_config: Dict[str, Any],
    engine: str,
    output_dir: str,
    rule_config_name: str,
    attribution: bool,
    attribution_mode: str,
    enable_map_columns: bool,
    rule_config_file: str,
    env: str,
    timeframe: str,
    topological_order: List,
    dep_metadata: Dict,
    global_run_id: str,
    rule_run_id: str,
) -> Dict[str, Any]:
    """
    Wrapper function to execute rule
    """
    return cbc_execution_logic(
        rule_config,
        engine,
        output_dir,
        rule_config_name,
        attribution,
        attribution_mode,
        enable_map_columns,
        rule_config_file,
        env,
        timeframe,
        topological_order,
        dep_metadata,
        global_run_id,
        rule_run_id,
    )
