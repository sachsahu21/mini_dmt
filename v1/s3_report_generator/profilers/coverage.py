"""
Sheets 3, 4, 5 — dt_datafile_coverage, date_col_coverage, coverage_audit.
"""
import pandas as pd


def build_dt_datafile_coverage(scan_results) -> pd.DataFrame:
    """
    Sheet 3.  No file reads — derived from S3 folder keys for partitioned datasets.
    Returns one row per ref_code + shi_category + partition_ym.
    """
    # TODO: implement
    raise NotImplementedError


def build_date_col_coverage(scan_results, manifest_df: pd.DataFrame) -> pd.DataFrame:
    """
    Sheet 4.  Requires reading file content.
    Returns one row per ref_code + shi_category + data_ym.
    """
    # TODO: implement
    raise NotImplementedError


def build_coverage_audit(
    dt_coverage: pd.DataFrame, date_coverage: pd.DataFrame
) -> pd.DataFrame:
    """
    Sheet 5.  Joined view; computes gap_type per yearmonth.
    """
    # TODO: implement
    raise NotImplementedError
