"""
Sheets 6, 7, 8 — dataset_columns, schema_drift_report, file_level_inventory.
"""
import pandas as pd


def build_dataset_columns(scan_results, deep_scan: bool = False) -> pd.DataFrame:
    """
    Sheet 6.  One row per ref_code + shi_category + column_name.
    Samples up to 100k rows per directory unless deep_scan is True.
    """
    # TODO: implement
    raise NotImplementedError


def build_schema_drift_report(scan_results) -> pd.DataFrame:
    """
    Sheet 7.  Compares column sets across files within the same directory.
    Only emits rows where status != ok.
    """
    # TODO: implement
    raise NotImplementedError


def build_file_level_inventory(scan_results) -> pd.DataFrame:
    """
    Sheet 8.  One row per physical file.  Only generated with --deep-scan.
    """
    # TODO: implement
    raise NotImplementedError
