"""
Sheet 13 — shi_nonshi_comparison.
Side-by-side metrics for datasets with both SHI and non-SHI splits.
"""
import pandas as pd


def build_shi_nonshi_comparison(
    inventory_df: pd.DataFrame,
    nric_df: pd.DataFrame,
    date_coverage_df: pd.DataFrame,
) -> pd.DataFrame:
    """
    Returns one DataFrame with columns:
        ref_code, metric, shi_val, nonshi_val, delta, delta_%
    Only includes ref_codes that have both shi and nonshi rows.
    """
    # TODO: implement
    raise NotImplementedError
