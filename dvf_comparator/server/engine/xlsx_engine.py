"""
XLSX Engine to write data to excel
"""

from typing import Optional
import pandas as pd


def reorder_df_cols(
    full_df: pd.DataFrame,
    source_key_columns: list[str],
    target_key_columns: list[str],
    source_check_columns: list[str],
    target_check_columns: list[str],
):
    """
    Reorder DataFrame columns for better readability in Excel output.
    """
    # --- Reordering logic ---
    # 1. Comparison_Status
    comparison_col = (
        ["COMPARISON_STATUS"] if "COMPARISON_STATUS" in full_df.columns else []
    )

    # 2. Key columns (handle case where source and target differ)
    key_cols = [
        col
        for col in (
            source_key_columns
            if set(source_key_columns) == set(target_key_columns)
            else source_key_columns + target_key_columns
        )
        if col in full_df.columns
    ]

    # 3. Other non-check columns (exclude keys, check cols, variance, Comparison_Status)
    check_pairs = dict(zip(source_check_columns, target_check_columns))
    expanded_check_cols, sysflag_cols = [], []
    rename_map = {}
    drop_cols = []
    for src, trg in check_pairs.items():
        src_col, trg_col = f"{src}_SRC1", f"{trg}_SRC2"
        base_name = src if src == trg else f"{src}_SRC1_{trg}_SRC2"

        # SRC1/SRC2/VARIANCE cols
        cols_to_add = [src_col, trg_col, f"VARIANCE_{base_name}"]

        # Append only existing columns
        expanded_check_cols += [c for c in cols_to_add if c in full_df.columns]

        # Variance + Sysflag
        for prefix, target_list in [
            ("_SYSFLAG", sysflag_cols),
        ]:
            col_name = f"{prefix}_{base_name}"
            if col_name in full_df.columns:
                target_list.append(col_name)
    excluded_cols = set(
        comparison_col + key_cols + expanded_check_cols + sysflag_cols
    )
    other_cols = [c for c in full_df.columns if c not in excluded_cols]
    other_cols_secondary = other_cols.copy()
    for col in other_cols:
        if (col.endswith("_SRC1") or col.endswith("_SRC2")) and not (
            col.startswith("_SYSFLAG_") or col.startswith("VARIANCE_")
        ):
            base_name = col[:-5]
            if col.endswith("_SRC1"):
                rename_map[col] = base_name
                other_cols_secondary.remove(col)
            if col.endswith("_SRC2"):
                drop_cols.append(col)
                other_cols_secondary.append(base_name)
    full_df = full_df.rename(columns=rename_map)
    full_df = full_df.drop(columns=drop_cols)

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

    priority_map = {col: i for i, col in enumerate(preferred_order)}
    default_rank = len(priority_map)
    other_cols_secondary.sort(key=lambda x: priority_map.get(x, default_rank))

    # 4. Final order
    new_order = (
        comparison_col
        + key_cols
        + other_cols_secondary
        + expanded_check_cols
        + sysflag_cols
    )
    new_order = [c for c in new_order if c in full_df.columns]
    return full_df[new_order]


def safe_write(ws, row, col, value, cell_format=None):
    """
    Replace 0 with empty space
    """
    ws.write(row, col, "" if value == 0 else value, cell_format)


def prepare_summary_counts(df: pd.DataFrame, hardcoded_values: list, target_col: str):
    """
    Prepares all aggregates for each asset class.
    Returns dict: {asset_class: {"counts": {kra: {...}}, "totals": {...}}}
    """
    result = {}
    asset_classes = df[target_col].dropna().unique()

    for asset_class in asset_classes:
        asset_df = df[df[target_col] == asset_class]

        kra_holding_counts = asset_df[
            asset_df["SECURITY_TYPE"].str.lower() == "holding"
        ]["COMPARISON_STATUS"].value_counts()
        kra_benchmark_counts = asset_df[
            asset_df["SECURITY_TYPE"].str.lower() == "benchmark"
        ]["COMPARISON_STATUS"].value_counts()
        kra_mv_high_counts = asset_df[
            (asset_df["EXPOSURE_BUCKET"].str.lower() == "high")
            & (asset_df["SECURITY_TYPE"].str.lower() == "holding")
        ]["COMPARISON_STATUS"].value_counts()
        kra_mv_med_counts = asset_df[
            (asset_df["EXPOSURE_BUCKET"].str.lower() == "med")
            & (asset_df["SECURITY_TYPE"].str.lower() == "holding")
        ]["COMPARISON_STATUS"].value_counts()
        kra_mv_low_counts = asset_df[
            (asset_df["EXPOSURE_BUCKET"].str.lower() == "low")
            & (asset_df["SECURITY_TYPE"].str.lower() == "holding")
        ]["COMPARISON_STATUS"].value_counts()

        total_holdings = asset_df[
            asset_df["SECURITY_TYPE"].str.lower() == "holding"
        ]["COMPARISON_STATUS"].count()
        total_benchmarks = asset_df[
            asset_df["SECURITY_TYPE"].str.lower() == "benchmark"
        ]["COMPARISON_STATUS"].count()
        total_mv_gt_5m = asset_df[
            (asset_df["EXPOSURE_BUCKET"].str.lower() == "high")
            & (asset_df["SECURITY_TYPE"].str.lower() == "holding")
        ]["COMPARISON_STATUS"].count()
        total_mv_5m_1m = asset_df[
            (asset_df["EXPOSURE_BUCKET"].str.lower() == "med")
            & (asset_df["SECURITY_TYPE"].str.lower() == "holding")
        ]["COMPARISON_STATUS"].count()
        total_mv_lt_1m = asset_df[
            (asset_df["EXPOSURE_BUCKET"].str.lower() == "low")
            & (asset_df["SECURITY_TYPE"].str.lower() == "holding")
        ]["COMPARISON_STATUS"].count()

        counts = {}
        for val in hardcoded_values:
            if val == "Total":
                counts[val] = {
                    "holdings": total_holdings,
                    "mv_high": total_mv_gt_5m,
                    "mv_med": total_mv_5m_1m,
                    "mv_low": total_mv_lt_1m,
                    "benchmarks": total_benchmarks,
                }
            else:
                counts[val] = {
                    "holdings": kra_holding_counts.get(val, 0),
                    "mv_high": kra_mv_high_counts.get(val, 0),
                    "mv_med": kra_mv_med_counts.get(val, 0),
                    "mv_low": kra_mv_low_counts.get(val, 0),
                    "benchmarks": kra_benchmark_counts.get(val, 0),
                }

        result[asset_class] = {
            "counts": counts,
            "totals": {
                "holdings": total_holdings,
                "benchmarks": total_benchmarks,
                "mv_high": total_mv_gt_5m,
                "mv_med": total_mv_5m_1m,
                "mv_low": total_mv_lt_1m,
            },
        }
    return result


def write_summary_data_xlsxwriter(
    writer, sheet_name, summary_data, df, security_type: Optional[str] = None
):
    """
    Writes the Summary sheet based on summary_data and detailed dataframe df.
    """
    workbook = writer.book
    worksheet = workbook.add_worksheet(sheet_name)

    # ---------- Formats ----------
    header_format = workbook.add_format(
        {
            "bold": True,
            "align": "center",
            "valign": "vcenter",
            "font_name": "Bahnschrift",
            "font_size": 12,
            "bg_color": "#DAE9F8",
        }
    )

    value_format = workbook.add_format(
        {
            "align": "center",
            "valign": "vcenter",
            "font_name": "Bahnschrift",
            "font_size": 11,
        }
    )

    bold_center_format = workbook.add_format(
        {
            "bold": True,
            "align": "center",
            "valign": "vcenter",
            "font_name": "Bahnschrift",
            "font_size": 11,
        }
    )

    pass_rect_format = workbook.add_format(
        {
            "bold": True,
            "align": "center",
            "valign": "vcenter",
            "font_name": "Bahnschrift",
            "font_size": 11,
            "font_color": "#006100",  # dark green
        }
    )
    fail_rect_format = workbook.add_format(
        {
            "bold": True,
            "align": "center",
            "valign": "vcenter",
            "font_name": "Bahnschrift",
            "font_size": 11,
            "font_color": "#CF2227",  # dark red
        }
    )
    explanation_format = workbook.add_format(
        {
            "align": "center",
            "valign": "vcenter",
            "font_name": "Bahnschrift",
            "font_size": 11,
            "text_wrap": True,
            "font_color": "#B3512A",
        }
    )

    header_total_active_format = workbook.add_format(
        {
            "bold": True,
            "align": "center",
            "valign": "vcenter",
            "font_name": "Bahnschrift",
            "font_size": 11,
            "bg_color": "#D9D9D9",  # gray
            "text_wrap": True,
        }
    )

    header_market_gt_5m_format = workbook.add_format(
        {
            "bold": True,
            "align": "center",
            "valign": "vcenter",
            "font_name": "Bahnschrift",
            "font_size": 11,
            "bg_color": "#FBE2D5",  # light orange/pink
            "text_wrap": True,
        }
    )

    header_market_5m_1m_format = workbook.add_format(
        {
            "bold": True,
            "align": "center",
            "valign": "vcenter",
            "font_name": "Bahnschrift",
            "font_size": 11,
            "bg_color": "#DAF6DE",  # light green
            "text_wrap": True,
        }
    )
    header_market_ls_1m_format = workbook.add_format(
        {
            "bold": True,
            "align": "center",
            "valign": "vcenter",
            "font_name": "Bahnschrift",
            "font_size": 11,
            "bg_color": "#FBEFFA",  # light pink
            "text_wrap": True,
        }
    )
    footer_header_format = workbook.add_format(
        {
            "align": "center",
            "valign": "vcenter",
            "font_name": "Bahnschrift",
            "font_size": 11,
            "bg_color": "#E8E8E8",
            "bold": True,
        }
    )

    # Market variables
    total_active_holdings = "Total Active Holdings compared"
    market_value_gt_5m = "Market Value\n> $5M"
    market_value_5m_1m = "Market Value\n$5M - $1M"
    market_value_lt_1m = "Market Value\n< $1M"
    total_active_benchmarks = "Total Active Benchmarks compared"

    col_color_map = {
        2: header_total_active_format,
        3: header_market_gt_5m_format,
        4: header_market_5m_1m_format,
        5: header_market_ls_1m_format,
        7: header_total_active_format,
    }

    # ---------- Write Header Section ----------
    row = 1  # Excel row 2
    # Header rows: Report Rule, Primary Key, Source 1, Source 2, Report Status, Timestamp
    header_rows = [
        summary_data[0],  # Report Rule
        summary_data[1],  # Primary Key
        summary_data[2],  # Source One
        summary_data[3],  # Source Two
        summary_data[18],  # Report Status
        summary_data[7],  # Date of Report Generation
    ]

    for idx, (title, value) in enumerate(header_rows):
        worksheet.write(row + idx, 1, title, bold_center_format)
        if title == "Report Status":
            fmt = (
                fail_rect_format
                if str(value).strip().upper() == "FAIL"
                else pass_rect_format
            )
            worksheet.merge_range(row + idx, 2, row + idx, 4, value, fmt)
            explanation_text = "Fail : If all security differences are explainable\nPass : Otherwise"
            worksheet.merge_range(
                row + idx,
                5,
                row + idx,
                9,
                explanation_text,
                explanation_format,
            )
        else:
            worksheet.merge_range(
                row + idx, 2, row + idx, 4, value, value_format
            )

    # Leave 3-row gap
    row += len(header_rows) + 3  # row = 10

    # ---------- Asset Class Boxes ----------
    hardcoded_values = [
        "Clean",
        "Missing in Aladdin",
        "Tolerance",
        "Known Error",
        "Unexplained",
        "Total",
    ]
    candidates = [
        "ASSET_CLASS",
        "ASSET CLASS",
    ]
    target_col = next((c for c in candidates if c in df.columns), None)
    summary_counts = None
    if target_col:
        summary_counts = prepare_summary_counts(
            df=df, hardcoded_values=hardcoded_values, target_col=target_col
        )

        for asset_class, metrics in summary_counts.items():
            counts = metrics["counts"]
            written_rows = []

            for idx, val in enumerate(hardcoded_values):
                if val == "Clean":
                    # skip Clean if all zeros
                    total_clean = sum(counts[val].values())
                    if total_clean == 0 and not security_type:
                        continue

                current_row = (
                    row  # always use the real row pointer, not start_row+idx
                )
                written_rows.append(current_row)
                is_total = val == "Total"
                worksheet.write(
                    current_row,
                    1,
                    val,
                    header_total_active_format if is_total else value_format,
                )

                data = counts[val]
                safe_write(
                    worksheet,
                    current_row,
                    2,
                    data["holdings"],
                    header_total_active_format if is_total else col_color_map[2],
                )
                safe_write(
                    worksheet,
                    current_row,
                    3,
                    data["mv_high"],
                    header_total_active_format if is_total else col_color_map[3],
                )
                safe_write(
                    worksheet,
                    current_row,
                    4,
                    data["mv_med"],
                    header_total_active_format if is_total else col_color_map[4],
                )
                safe_write(
                    worksheet,
                    current_row,
                    5,
                    data["mv_low"],
                    header_total_active_format if is_total else col_color_map[5],
                )
                safe_write(
                    worksheet,
                    current_row,
                    7,
                    data["benchmarks"],
                    header_total_active_format if is_total else col_color_map[7],
                )
                row += 1

            if written_rows:  # only if we wrote something
                worksheet.merge_range(
                    min(written_rows),
                    0,
                    max(written_rows),
                    0,
                    asset_class,
                    header_format,
                )
                row += 1  # spacing after asset class
                worksheet.set_row(row - 1, 4)

        # Write the headers in row 8 (Excel index = 7)
        worksheet.write(8, 2, total_active_holdings, header_total_active_format)
        worksheet.write(8, 3, market_value_gt_5m, header_market_gt_5m_format)
        worksheet.write(8, 4, market_value_5m_1m, header_market_5m_1m_format)
        worksheet.write(8, 5, market_value_lt_1m, header_market_ls_1m_format)
        worksheet.write(
            8,
            7,
            total_active_benchmarks,
            header_total_active_format,
        )

        # Set column widths for readability
        worksheet.set_column("A:A", 20)
        worksheet.set_column("B:B", 36)
        worksheet.set_column("C:E", 16)
        worksheet.set_column("F:F", 16)
        worksheet.set_column("G:G", 1)
        worksheet.set_column("H:H", 16)
        if security_type == "Position":
            worksheet.set_column("H:H", None, None, {"hidden": True})
        worksheet.set_row(5, 30)
        worksheet.set_row(7, 4)
        worksheet.set_row(8, 70)
        worksheet.set_row(9, 4)

    # ---------- Footer Section ----------
    footer_rows = [summary_data[4], summary_data[5]]

    footer_start_row = row

    # Write header row (B & C columns)
    worksheet.write(
        footer_start_row, 1, "Attribute Name", footer_header_format
    )
    worksheet.write(footer_start_row, 2, "Threshold", footer_header_format)
    worksheet.set_row(footer_start_row, 20)
    for _, item in enumerate(footer_rows):
        # If tuple with dict inside
        if (
            isinstance(item, tuple)
            and len(item) > 1
            and isinstance(item[1], dict)
        ):
            dict_data = item[1]
            for offset, (k, v) in enumerate(dict_data.items()):
                current_row = footer_start_row + 1 + offset
                worksheet.write(current_row, 1, k, value_format)
                worksheet.write(current_row, 2, v, value_format)
                worksheet.set_row(current_row, 20)
                worksheet.set_row(
                    current_row, 20, None, {"hidden": True, "level": 1}
                )
    worksheet.set_row(footer_start_row, None, None, {"collapsed": True})
    worksheet.outline_settings(
        visible=True,
        symbols_below=False,
        symbols_right=False,
        auto_style=False,
    )
    if summary_counts:
        return summary_counts
