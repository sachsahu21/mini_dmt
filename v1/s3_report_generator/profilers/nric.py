"""
Sheets 9, 10, 11 — yearmonth_stats, nric_coverage_report, nric_date_null_risk.
"""
import pandas as pd


def build_yearmonth_stats(scan_results, manifest_df: pd.DataFrame) -> pd.DataFrame:
    """
    Sheet 9.  Row volume + NRIC completeness per dataset per yearmonth.
    """
    # TODO: implement
    raise NotImplementedError


def build_nric_coverage_report(scan_results, manifest_df: pd.DataFrame) -> pd.DataFrame:
    """
    Sheet 10.  Dataset-level NRIC completeness summary.
    """
    # TODO: implement
    raise NotImplementedError


def build_nric_date_null_risk(scan_results, manifest_df: pd.DataFrame) -> pd.DataFrame:
    """
    Sheet 11.  Rows where NRIC is valid but date_col is null.
    """
    # TODO: implement
    raise NotImplementedError
