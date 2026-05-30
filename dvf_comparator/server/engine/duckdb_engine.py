"""
Write to excel using duckdb
"""

from datetime import datetime
from typing import Dict, List
from io import BytesIO
import math
import duckdb
import pandas as pd
from dvf_comparator.server.engine.xlsx_engine import reorder_df_cols
from dvf_comparator.server.internals.constants import RuleKeys as K
from dvf_comparator.server.engine.xlsx_engine import (
    write_summary_data_xlsxwriter,
)


def write_duckdb_parquet_to_sheet(
    con,
    parquet_path,
    writer,
    batch_size,
    source_key_columns,
    target_key_columns,
    source_check_columns,
    target_check_columns,
):
    """
    Write to excel sheet from parquet using duckdb with automatic sheet splitting.
    All fonts are set to Bahnschrift.
    """

    excel_row_limit = 1_048_576
    data_row_limit = excel_row_limit - 2  # 2 header rows

    offset = 0
    all_dfs = []

    while True:
        query = f"""
            SELECT * FROM read_parquet('{parquet_path}/*.parquet')
            LIMIT {batch_size} OFFSET {offset}
        """
        df = con.execute(query).fetchdf()
        if df.empty:
            break
        all_dfs.append(df)
        offset += batch_size

    if not all_dfs:
        return

    full_df = pd.concat(all_dfs, ignore_index=True)

    # Reorder columns
    reordered_df = reorder_df_cols(
        full_df=full_df,
        source_key_columns=source_key_columns,
        target_key_columns=target_key_columns,
        source_check_columns=source_check_columns,
        target_check_columns=target_check_columns,
    )
    if "EXPOSURE" in reordered_df.columns:
        reordered_df = reordered_df.sort_values(by="EXPOSURE", ascending=False)

    workbook = writer.book

    cols_to_write = [
        c
        for c in reordered_df.columns
        if not (c.startswith("_SYSFLAG_") or c == "MISMATCH_COUNT")
    ]

    total_rows = len(reordered_df)
    start_idx = 0
    sheet_number = 1

    while start_idx < total_rows:
        end_idx = min(start_idx + data_row_limit, total_rows)
        sheet_name = (
            "Detailed1" if sheet_number == 1 else f"Detailed{sheet_number}"
        )
        worksheet = workbook.add_worksheet(sheet_name)

        # === Define formats with Bahnschrift font ===
        header_fmt = workbook.add_format(
            {
                "bold": True,
                "align": "center",
                "valign": "vcenter",
                "bg_color": "#DAE9F8",
                "border": 1,
                "font_name": "Bahnschrift",
            }
        )
        wamco_fmt = workbook.add_format(
            {"bg_color": "#E9F7FD", "border": 1, "font_name": "Bahnschrift"}
        )
        aladdin_fmt = workbook.add_format(
            {"bg_color": "#FBEFFA", "border": 1, "font_name": "Bahnschrift"}
        )
        variance_fmt = workbook.add_format(
            {"border": 1, "font_name": "Bahnschrift"}
        )
        tol_fmt = workbook.add_format(
            {"bg_color": "#C1F0C8", "font_name": "Bahnschrift"}
        )
        missing_fmt = workbook.add_format(
            {"bg_color": "#FBE2D5", "font_name": "Bahnschrift"}
        )
        exposure_fmt = workbook.add_format(
            {"num_format": "#,##,##0", "border": 1, "font_name": "Bahnschrift"}
        )

        # === First Row (merged headers for SRC1+SRC2+VARIANCE) ===
        for src_col, trg_col in zip(
            source_check_columns, target_check_columns
        ):
            src1 = f"{src_col}_SRC1"
            src2 = f"{trg_col}_SRC2"
            var = (
                f"VARIANCE_{src_col.upper()}"
                if src_col == trg_col
                else f"VARIANCE_{src1.upper()}_{src2.upper()}"
            )

            if not all(c in cols_to_write for c in [src1, src2, var]):
                continue

            start_col = cols_to_write.index(src1)
            end_col = cols_to_write.index(var)

            merged_label = (
                src_col
            )

            worksheet.merge_range(
                0, start_col, 0, end_col, merged_label, header_fmt
            )

        # === Second Row: individual column headers ===
        for col_idx, col in enumerate(cols_to_write):
            header_val = col
            if col.endswith("_SRC1"):
                header_val = "WAMCO"
            elif col.endswith("_SRC2") and not col.startswith("VARIANCE_"):
                header_val = "ALADDIN"
            elif col.startswith("VARIANCE_"):
                header_val = "VARIANCE"
            worksheet.write(1, col_idx, header_val, header_fmt)

        # === Write Data Rows ===
        for row_offset, row_idx in enumerate(range(start_idx, end_idx)):
            row = reordered_df.iloc[row_idx]
            excel_row = row_offset + 2  # start after 2 header rows
            for col_idx, col in enumerate(cols_to_write):
                val = row[col]

                if isinstance(val, float) and (
                    math.isnan(val) or math.isinf(val)
                ):
                    val = None

                fmt = workbook.add_format(
                    {"font_name": "Bahnschrift"}
                )  # default

                if col.endswith("_SRC1"):
                    fmt = wamco_fmt
                elif col.endswith("_SRC2") and not col.startswith("VARIANCE_"):
                    fmt = aladdin_fmt
                elif col.startswith("VARIANCE_"):
                    sysflag_col = col.replace("VARIANCE_", "_SYSFLAG_")
                    if (
                        sysflag_col in reordered_df.columns
                        and row[sysflag_col] == 1
                    ):
                        fmt = missing_fmt
                    else:
                        fmt = variance_fmt
                elif col.lower() in ["exposure", "market_value_usd"]:
                    fmt = exposure_fmt

                if col.lower() == "comparison_status":
                    if val in ("Tolerance", "Clean"):
                        fmt = tol_fmt
                    elif val == "Missing in Aladdin":
                        fmt = missing_fmt

                worksheet.write(excel_row, col_idx, val, fmt)

        start_idx = end_idx
        sheet_number += 1

    return reordered_df


def get_parquet_row_count(parquet_path: str) -> int:
    """
    Get row count from parquet
    """
    con = duckdb.connect()
    result = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{parquet_path}/*.parquet')"
    ).fetchone()
    con.close()
    return result[0]


def reorder_dataframe_columns(df, dep_metadata: dict, topological_order: list):
    """
    Reorder attribution df columns
    """
    preferred_order = [
        "ASSET CLASS",
        "ASSET_CLASS",
        "MARKET_VALUE_USD",
        "SECURITY_STATUS",
        "SECURITY_TYPE",
        "SECURITY_NAME",
        "PORTFOLIO_TYPE",
        "PORTFOLIO_NAME",
        "EXPOSURE",
        "EXPOSURE_BUCKET",
        "KEDB_STATUS",
        "MISMATCH_COUNT",
    ]

    seen = set()
    final_columns = []
    rename_map = {}
    drop_cols = []
    all_check_cols = set()
    for rc in dep_metadata:
        src_cols = dep_metadata[rc].get("source_one_check_columns", [])
        trg_cols = dep_metadata[rc].get("source_two_check_columns", [])
        all_check_cols.update(src_cols)
        all_check_cols.update(trg_cols)
    all_check_cols_upper = {col.upper() for col in all_check_cols}

    # 0 Drop unncessary columns
    for col in df.columns:
        if (col.endswith("_SRC1") or col.endswith("_SRC2")) and not (
            col.startswith("_SYSFLAG_") or col.startswith("VARIANCE_")
        ):
            base_name = col[:-5]
            if base_name not in all_check_cols_upper:
                if col.endswith("_SRC1"):
                    rename_map[col] = base_name
                if col.endswith("_SRC2"):
                    drop_cols.append(col)
    df = df.rename(columns=rename_map)
    df = df.drop(columns=drop_cols)

    df_column_map = {col.upper(): col for col in df.columns}

    def add_column(name_upper):
        if name_upper in df_column_map:
            col = df_column_map[name_upper]
            if col not in seen:
                final_columns.append(col)
                seen.add(col)

    # 1. Add comparison status
    add_column("COMPARISON_STATUS")

    # 2. ROOT_CAUSE
    add_column("ROOT_CAUSE")

    # 3. Key columns
    key_cols = dep_metadata[topological_order[0]]["key_columns"]
    for col in key_cols:
        add_column(col.upper())

    # 2. Other metadata/utility columns
    filtered_cols = [
        col
        for col in df.columns
        if (
            not col.startswith("_SYSFLAG_")
            and col != "ROOT_CAUSE"
            and not col.endswith("_SRC1")
            and not col.endswith("_SRC2")
            and not col.startswith("VARIANCE_")
        )
    ]
    priority_map = {col: i for i, col in enumerate(preferred_order)}
    default_rank = len(priority_map)
    filtered_cols.sort(key=lambda x: priority_map.get(x, default_rank))

    # 3. Add in the correct order
    for col in filtered_cols:
        add_column(col)

    # 4. Check columns (final rule first) grouped as SRC1, SRC2, variance
    for rule in topological_order[::-1]:
        src_cols = dep_metadata[rule].get("source_one_check_columns", [])
        trg_cols = dep_metadata[rule].get("source_two_check_columns", [])
        for src_col, trg_col in zip(src_cols, trg_cols):
            add_column(f"{src_col}_SRC1".upper())
            add_column(f"{trg_col}_SRC2".upper())
            base_name = (
                src_col
                if src_col == trg_col
                else f"{src_col}_SRC1_{trg_col}_SRC2"
            )
            add_column(f"VARIANCE_{base_name}".upper())
    for col in df.columns:
        if col not in seen:
            final_columns.append(col)
            seen.add(col)
    return df[final_columns]


def generate_attribution_excel(
    dep_metadata: Dict,
    attr_dir: str,
    topological_order: List,
    attribution_rule_config: str,
    yml_source: str,
    env: str,
    attribution_mode: str,
    timeframe: str,
    summary_data: list[tuple],
) -> bytes:
    """
    Generate_attribution_excel
    """
    # Connect to DuckDB and read the attribution parquet
    excel_row_limit = 1_048_576
    data_row_limit = excel_row_limit - 2
    now = datetime.now().astimezone().replace(microsecond=0)
    date_of_report_generation = f"{now.isoformat()} ({now.tzname()})"
    source_check_columns = []
    target_check_columns = []
    for rule in reversed(topological_order):
        rule_meta = dep_metadata[rule]
        src_one_cols = [
            col.upper()
            for col in rule_meta.get("source_one_check_columns", [])
        ]
        src_two_cols = [
            col.upper()
            for col in rule_meta.get("source_two_check_columns", [])
        ]
        source_check_columns.extend(src_one_cols)
        target_check_columns.extend(src_two_cols)

    con = duckdb.connect()
    unordered_attribution_df = con.execute(
        f"SELECT * FROM read_parquet('{attr_dir}/*.parquet')"
    ).fetchdf()
    attribution_df = reorder_dataframe_columns(
        unordered_attribution_df, dep_metadata, topological_order
    )

    # -------------------- Write to Excel sheet --------------------
    buffer = BytesIO()
    with pd.ExcelWriter(buffer, engine=K.Miscellaneous.XLSXWRITER) as writer:
        if "EXPOSURE" in attribution_df.columns:
            attribution_df = attribution_df.sort_values(
                by="EXPOSURE", ascending=False
            )

        workbook = writer.book

        cols_to_write = [
            c
            for c in attribution_df.columns
            if not (c.startswith("_SYSFLAG_") or c == "MISMATCH_COUNT")
        ]

        total_rows = len(attribution_df)
        start_idx = 0
        sheet_number = 1

        while start_idx < total_rows:
            end_idx = min(start_idx + data_row_limit, total_rows)
            sheet_name = (
                "Detailed1" if sheet_number == 1 else f"Detailed{sheet_number}"
            )
            worksheet = workbook.add_worksheet(sheet_name)

            # === Define formats with Bahnschrift font ===
            header_fmt = workbook.add_format(
                {
                    "bold": True,
                    "align": "center",
                    "valign": "vcenter",
                    "bg_color": "#DAE9F8",
                    "border": 1,
                    "font_name": "Bahnschrift",
                }
            )
            wamco_fmt = workbook.add_format(
                {
                    "bg_color": "#E9F7FD",
                    "border": 1,
                    "font_name": "Bahnschrift",
                }
            )
            aladdin_fmt = workbook.add_format(
                {
                    "bg_color": "#FBEFFA",
                    "border": 1,
                    "font_name": "Bahnschrift",
                }
            )
            variance_fmt = workbook.add_format(
                {"border": 1, "font_name": "Bahnschrift"}
            )
            tol_fmt = workbook.add_format(
                {"bg_color": "#C1F0C8", "font_name": "Bahnschrift"}
            )
            missing_fmt = workbook.add_format(
                {"bg_color": "#FBE2D5", "font_name": "Bahnschrift"}
            )
            exposure_fmt = workbook.add_format(
                {
                    "num_format": "#,##,##0",
                    "border": 1,
                    "font_name": "Bahnschrift",
                }
            )

            # === First Row (merged headers for SRC1+SRC2+VARIANCE) ===
            for src_col, trg_col in zip(
                source_check_columns, target_check_columns
            ):
                src1 = f"{src_col}_SRC1"
                src2 = f"{trg_col}_SRC2"
                var = (
                    f"VARIANCE_{src_col.upper()}"
                    if src_col == trg_col
                    else f"VARIANCE_{src1.upper()}_{src2.upper()}"
                )

                if not all(c in cols_to_write for c in [src1, src2, var]):
                    continue

                start_col = cols_to_write.index(src1)
                end_col = cols_to_write.index(var)

                merged_label = src_col

                worksheet.merge_range(
                    0, start_col, 0, end_col, merged_label, header_fmt
                )

            # === Second Row: individual column headers ===
            for col_idx, col in enumerate(cols_to_write):
                header_val = col
                if col.endswith("_SRC1"):
                    header_val = "WAMCO"
                elif col.endswith("_SRC2") and not col.startswith("VARIANCE_"):
                    header_val = "ALADDIN"
                elif col.startswith("VARIANCE_"):
                    header_val = "VARIANCE"
                worksheet.write(1, col_idx, header_val, header_fmt)

            # === Write Data Rows ===
            for row_offset, row_idx in enumerate(range(start_idx, end_idx)):
                row = attribution_df.iloc[row_idx]
                excel_row = row_offset + 2  # start after 2 header rows
                for col_idx, col in enumerate(cols_to_write):
                    val = row[col]

                    if isinstance(val, float) and (
                        math.isnan(val) or math.isinf(val)
                    ):
                        val = None

                    fmt = workbook.add_format(
                        {"font_name": "Bahnschrift"}
                    )  # default

                    if col.endswith("_SRC1"):
                        fmt = wamco_fmt
                    elif col.endswith("_SRC2") and not col.startswith(
                        "VARIANCE_"
                    ):
                        fmt = aladdin_fmt
                    elif col.startswith("VARIANCE_"):
                        sysflag_col = col.replace("VARIANCE_", "_SYSFLAG_")
                        if (
                            sysflag_col in attribution_df.columns
                            and row[sysflag_col] == 1
                        ):
                            fmt = missing_fmt
                        else:
                            fmt = variance_fmt
                    elif col.lower() in ["exposure", "market_value_usd"]:
                        fmt = exposure_fmt

                    if col.lower() == "comparison_status":
                        if val == "Tolerance":
                            fmt = tol_fmt
                        elif val == "Missing in Aladdin":
                            fmt = missing_fmt

                    worksheet.write(excel_row, col_idx, val, fmt)

            start_idx = end_idx
            sheet_number += 1

        # -------------------- Build summary sheet --------------------
        # --- Summary ---
        write_summary_data_xlsxwriter(
            writer, K.Miscellaneous.SUMMARY, summary_data, attribution_df
        )
        workbook = writer.book
        workbook.worksheets_objs.insert(0, workbook.worksheets_objs.pop(-1))

    buffer.seek(0)
    return buffer.getvalue()
