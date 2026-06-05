"""
openpyxl-based Excel writer.
Handles multi-sheet output, header formatting, column auto-fit, and colour-coding.
"""
from __future__ import annotations
import pandas as pd
from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill, Alignment
from openpyxl.utils import get_column_letter
from openpyxl.utils.dataframe import dataframe_to_rows


# Colour palette
FILL_HEADER = PatternFill("solid", fgColor="D9D9D9")
FILL_RED    = PatternFill("solid", fgColor="FF9999")
FILL_AMBER  = PatternFill("solid", fgColor="FFD966")
FILL_GREEN  = PatternFill("solid", fgColor="92D050")
FILL_GRAY   = PatternFill("solid", fgColor="BFBFBF")


def write_report(sheets: dict[str, pd.DataFrame], output_path: str) -> None:
    """
    Write all report sheets to an Excel file.

    Parameters
    ----------
    sheets : dict mapping sheet_name -> DataFrame
    output_path : destination .xlsx path
    """
    wb = Workbook()
    wb.remove(wb.active)  # remove default blank sheet

    for sheet_name, df in sheets.items():
        ws = wb.create_sheet(title=sheet_name[:31])  # Excel 31-char limit
        _write_sheet(ws, df, sheet_name)

    wb.save(output_path)


def _write_sheet(ws, df: pd.DataFrame, sheet_name: str) -> None:
    # Write rows
    for r_idx, row in enumerate(dataframe_to_rows(df, index=False, header=True), start=1):
        for c_idx, value in enumerate(row, start=1):
            cell = ws.cell(row=r_idx, column=c_idx, value=value)
            if r_idx == 1:
                cell.font = Font(bold=True)
                cell.fill = FILL_HEADER
                cell.alignment = Alignment(horizontal="center")

    # Freeze header row
    ws.freeze_panes = "A2"

    # Apply colour rules per sheet
    _apply_colour_rules(ws, df, sheet_name)

    # Auto-fit column widths
    for col in ws.columns:
        max_len = max((len(str(cell.value or "")) for cell in col), default=0)
        ws.column_dimensions[get_column_letter(col[0].column)].width = min(max_len + 4, 60)


def _apply_colour_rules(ws, df: pd.DataFrame, sheet_name: str) -> None:
    """Colour-code flag columns based on sheet-specific rules."""
    col_names = list(df.columns)

    # Shared helper
    def col_idx(name: str):
        try:
            return col_names.index(name) + 1
        except ValueError:
            return None

    # Sheet 2 — manifest_vs_s3_reconciliation: colour issue_type column
    if sheet_name == "manifest_vs_s3_reconciliation":
        ci = col_idx("issue_type")
        if ci:
            for row in ws.iter_rows(min_row=2, min_col=ci, max_col=ci):
                for cell in row:
                    if cell.value and cell.value != "ok":
                        cell.fill = FILL_RED

    # Sheet 5 — coverage_audit: colour gap_type
    if sheet_name == "coverage_audit":
        ci = col_idx("gap_type")
        if ci:
            GAP_FILLS = {
                "both":           FILL_GREEN,
                "partition_only": FILL_AMBER,
                "data_only":      FILL_RED,
                "no_date":        FILL_GRAY,
            }
            for row in ws.iter_rows(min_row=2, min_col=ci, max_col=ci):
                for cell in row:
                    fill = GAP_FILLS.get(str(cell.value or "").lower())
                    if fill:
                        cell.fill = fill

    # Sheet 11 — nric_date_null_risk: colour at_risk_%
    if sheet_name == "nric_date_null_risk":
        ci = col_idx("at_risk_%")
        if ci:
            for row in ws.iter_rows(min_row=2, min_col=ci, max_col=ci):
                for cell in row:
                    try:
                        val = float(cell.value)
                        if val >= 10:
                            cell.fill = FILL_RED
                        elif val >= 1:
                            cell.fill = FILL_AMBER
                    except (TypeError, ValueError):
                        pass

    # Sheet 12 — diagnosis_coverage_report: colour folder_flag
    if sheet_name == "diagnosis_coverage_report":
        ci = col_idx("folder_flag")
        if ci:
            for row in ws.iter_rows(min_row=2, min_col=ci, max_col=ci):
                for cell in row:
                    if cell.value == "all_null":
                        cell.fill = FILL_RED
                    elif cell.value == "partial_nulls":
                        cell.fill = FILL_AMBER
                    elif cell.value == "ok":
                        cell.fill = FILL_GREEN
