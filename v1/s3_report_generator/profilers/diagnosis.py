"""
Sheet 12 — diagnosis_coverage_report.
File-level diag_col null rate with folder-level flag.
"""
import pandas as pd


def build_diagnosis_coverage(scan_results, manifest_df: pd.DataFrame) -> pd.DataFrame:
    """
    Returns one row per ref_code + shi_category + filename.
    folder_flag: 'all_null' | 'partial_nulls' | 'ok' | 'no_diag_col'
    """
    # TODO: implement
    raise NotImplementedError
