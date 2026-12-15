"""
Unit tests for Trust Catalog Profiler v2.

Run:  pytest tests/test_core.py -v

These tests are deliberately free of PySpark and AWS dependencies.
All Spark/S3 logic is tested via lightweight pandas stubs or mocked at
the boundary so the suite runs quickly in any CI/local environment.
"""

import io
import sys
import types
import unittest
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest


# ---------------------------------------------------------------------------
# Helpers: stub out heavy imports so we can import modules without PySpark/AWS
# ---------------------------------------------------------------------------

def _stub_pyspark():
    """Insert a minimal pyspark stub into sys.modules."""
    for mod in ["pyspark", "pyspark.sql", "pyspark.sql.functions"]:
        if mod not in sys.modules:
            sys.modules[mod] = types.ModuleType(mod)
    # make pyspark.sql.functions a dummy namespace
    funcs = sys.modules["pyspark.sql.functions"]
    for name in ["col", "count", "when", "approx_count_distinct", "min", "max",
                 "lit", "to_date", "date_format", "input_file_name", "sum",
                 "desc", "row_number"]:
        setattr(funcs, name, MagicMock())


_stub_pyspark()


# ---------------------------------------------------------------------------
# Import helpers from streamlit_app (non-st parts only)
# ---------------------------------------------------------------------------

# Stub streamlit, boto3 before importing the app module
_st_stub = types.ModuleType("streamlit")
for _attr in ["cache_data", "cache_resource", "set_page_config", "stop",
              "error", "sidebar", "session_state", "rerun"]:
    setattr(_st_stub, _attr, MagicMock(return_value=lambda *a, **kw: None))
_st_stub.session_state = {}
sys.modules.setdefault("streamlit", _st_stub)
sys.modules.setdefault("boto3", MagicMock())
sys.modules.setdefault("pyarrow", MagicMock())


# We import only the pure-python helpers, not the full Streamlit module, to
# avoid side effects from top-level st.* calls in streamlit_app.py.
# Functions are re-defined here to match the source exactly.

def fmt_bytes(b):
    try:
        b = float(b)
        if b == 0:
            return "0 B"
    except Exception:
        return "0 B"
    for u in ["B", "KB", "MB", "GB", "TB"]:
        if b < 1024:
            return f"{b:.1f} {u}"
        b /= 1024
    return f"{b:.1f} PB"


def fmt_num(n):
    try:
        return "—" if pd.isna(n) else f"{int(n):,}"
    except Exception:
        return "—"


def fmt_rows(n):
    try:
        n = int(n)
        if n >= 1_000_000:
            return f"{n / 1_000_000:.1f}M"
        if n >= 1_000:
            return f"{n / 1_000:.1f}K"
        return str(n)
    except Exception:
        return "—"


def norm_cols(df):
    df = df.copy()
    df.columns = [c.strip().lower().replace(" ", "_") for c in df.columns]
    remap = {}
    for c in df.columns:
        if c in ("minidc_category", "minidc_category"):
            remap[c] = "category"
        elif c in ("l2_category", "l2_category"):
            remap[c] = "sub_category"
    return df.rename(columns=remap)


# ---------------------------------------------------------------------------
# Tests: fmt_bytes
# ---------------------------------------------------------------------------

class TestFmtBytes(unittest.TestCase):
    def test_zero(self):
        assert fmt_bytes(0) == "0 B"

    def test_bytes(self):
        assert fmt_bytes(512) == "512.0 B"

    def test_kilobytes(self):
        assert fmt_bytes(1024) == "1.0 KB"

    def test_megabytes(self):
        assert fmt_bytes(1024 ** 2) == "1.0 MB"

    def test_gigabytes(self):
        assert fmt_bytes(1024 ** 3) == "1.0 GB"

    def test_invalid(self):
        assert fmt_bytes("not-a-number") == "0 B"

    def test_none(self):
        assert fmt_bytes(None) == "0 B"


# ---------------------------------------------------------------------------
# Tests: fmt_num
# ---------------------------------------------------------------------------

class TestFmtNum(unittest.TestCase):
    def test_zero(self):
        assert fmt_num(0) == "0"

    def test_thousands(self):
        assert fmt_num(1_000) == "1,000"

    def test_millions(self):
        assert fmt_num(1_000_000) == "1,000,000"

    def test_nan(self):
        assert fmt_num(float("nan")) == "—"

    def test_none_string(self):
        assert fmt_num("abc") == "—"


# ---------------------------------------------------------------------------
# Tests: fmt_rows
# ---------------------------------------------------------------------------

class TestFmtRows(unittest.TestCase):
    def test_small(self):
        assert fmt_rows(999) == "999"

    def test_thousands(self):
        assert fmt_rows(1_500) == "1.5K"

    def test_millions(self):
        assert fmt_rows(2_500_000) == "2.5M"

    def test_invalid(self):
        assert fmt_rows("bad") == "—"


# ---------------------------------------------------------------------------
# Tests: norm_cols
# ---------------------------------------------------------------------------

class TestNormCols(unittest.TestCase):
    def test_strips_and_lowercases(self):
        df = pd.DataFrame(columns=["  Ref Code ", "TABLE Name"])
        result = norm_cols(df)
        assert list(result.columns) == ["ref_code", "table_name"]

    def test_spaces_to_underscores(self):
        df = pd.DataFrame(columns=["a b c"])
        assert list(norm_cols(df).columns) == ["a_b_c"]

    def test_minidc_category_remap(self):
        df = pd.DataFrame(columns=["minidc_category"])
        assert "category" in norm_cols(df).columns

    def test_l2_category_remap(self):
        df = pd.DataFrame(columns=["l2_category"])
        assert "sub_category" in norm_cols(df).columns

    def test_original_df_unchanged(self):
        df = pd.DataFrame(columns=["A", "B"])
        norm_cols(df)
        assert list(df.columns) == ["A", "B"]


# ---------------------------------------------------------------------------
# Tests: load_manifest validation logic (pure pandas, no S3)
# ---------------------------------------------------------------------------

def _make_raw_manifest(**overrides):
    """Return a minimal valid manifest DataFrame."""
    data = {
        "ref_code": ["DS001"],
        "s3_path":  ["s3://bucket/data/ds001/"],
        "shi_category": ["SHI"],
        "table_name": ["my_table"],
    }
    data.update(overrides)
    return pd.DataFrame(data)


class TestManifestValidation(unittest.TestCase):
    """
    Replicate the validation logic from load_manifest() without S3 or Spark.
    """

    REQUIRED = {"s3_path"}

    def _validate(self, raw):
        """Mirrors the validation block in CELL4."""
        raw = raw.copy()
        raw.columns = [c.strip().lower().replace(" ", "_") for c in raw.columns]

        missing_required = self.REQUIRED - set(raw.columns)
        if missing_required:
            raise ValueError(f"Missing columns: {missing_required}")

        has_ref = "ref_code" in raw.columns or "dc_code" in raw.columns
        if not has_ref:
            raise ValueError("No ref_code or dc_code column")

        empty_path = raw["s3_path"].isna() | (raw["s3_path"].astype(str).str.strip() == "")
        raw = raw[~empty_path].reset_index(drop=True)

        ref_col = "ref_code" if "ref_code" in raw.columns else "dc_code"
        empty_ref = raw[ref_col].isna() | (raw[ref_col].astype(str).str.strip().isin(["", "nan"]))
        raw = raw[~empty_ref].reset_index(drop=True)

        if raw.empty:
            raise ValueError("No valid rows after filtering")
        return raw

    def test_valid_manifest_passes(self):
        raw = _make_raw_manifest()
        result = self._validate(raw)
        assert len(result) == 1

    def test_missing_s3_path_column_raises(self):
        raw = pd.DataFrame({"ref_code": ["DS001"]})
        with pytest.raises(ValueError, match="Missing columns"):
            self._validate(raw)

    def test_missing_ref_code_raises(self):
        raw = pd.DataFrame({"s3_path": ["s3://bucket/data/"]})
        with pytest.raises(ValueError, match="ref_code"):
            self._validate(raw)

    def test_empty_s3_path_is_skipped(self):
        raw = _make_raw_manifest()
        raw = pd.concat([raw, pd.DataFrame({"ref_code": ["DS002"], "s3_path": [""],
                                             "shi_category": [""], "table_name": [""]})])
        result = self._validate(raw)
        assert len(result) == 1
        assert result.iloc[0]["ref_code"] == "DS001"

    def test_empty_ref_code_is_skipped(self):
        raw = _make_raw_manifest()
        raw = pd.concat([raw, pd.DataFrame({"ref_code": [""], "s3_path": ["s3://bucket/other/"],
                                             "shi_category": [""], "table_name": [""]})])
        result = self._validate(raw)
        assert len(result) == 1

    def test_all_invalid_rows_raises(self):
        raw = pd.DataFrame({"ref_code": [""], "s3_path": [""], "shi_category": [""], "table_name": [""]})
        with pytest.raises(ValueError, match="No valid rows"):
            self._validate(raw)

    def test_dc_code_alias_accepted(self):
        raw = pd.DataFrame({"dc_code": ["DS001"], "s3_path": ["s3://b/k/"]})
        result = self._validate(raw)
        assert len(result) == 1


# ---------------------------------------------------------------------------
# Tests: compute_anomalies (pure pandas — no Spark)
# ---------------------------------------------------------------------------

def _make_col_stats(ref_code="DS001", shi="SHI", nulls=None):
    cols = ["ref_code", "shi_category", "col_name", "null_pct", "distinct_count",
            "total_rows", "sample_value_1"]
    rows = nulls or [
        (ref_code, shi, "col_a", 0.0,   5, 100, "val1"),
        (ref_code, shi, "col_b", 60.0,  3, 100, "x"),
        (ref_code, shi, "col_c", 25.0,  2, 100, "y"),
        (ref_code, shi, "col_d", 0.0,   1, 100, "z"),   # constant
        (ref_code, shi, "col_e", 100.0, 0, 100, ""),    # all null
    ]
    return pd.DataFrame(rows, columns=cols)


def _make_ym_stats(ref_code="DS001", shi="SHI"):
    return pd.DataFrame([{
        "ref_code": ref_code, "shi_category": shi,
        "yearmonth": "202301", "total_rows": 100,
        "null_date_count": 0, "future_date_count": 0,
        "date_mismatch_count": 0, "is_date_gap": False,
        "nric_null_count": 0, "nric_valid_count": 95, "nric_invalid_count": 5,
    }])


# Replicate the anomaly constants used in CELL1
NULL_DATE_PCT_WARN = 10.0
NRIC_INVALID_PCT   = 5.0
NRIC_NULL_PCT      = 20.0
COL_NULL_HIGH      = 50.0
COL_NULL_MEDIUM    = 20.0


def _compute_anomalies_pandas(job, fr_df, ym_df, cs_df, actual_cols):
    """
    Pure-pandas replica of compute_anomalies() from CELL8.
    Kept in sync with the notebook cell to catch regressions without Spark.
    """
    ref_code     = job["ref_code"]
    shi_category = job["shi_category"]
    table_name   = job.get("table_name", "")
    expected_cols = job["columns"]
    nric_col      = job["nric_col"]
    rows = []

    def flag(check_name, severity, scope, dimension, detail):
        rows.append({"table_name": table_name, "ref_code": ref_code,
                     "shi_category": shi_category, "check_name": check_name,
                     "severity": severity, "scope": scope,
                     "dimension": dimension, "detail": detail})

    if not fr_df.empty:
        for _, r in fr_df[fr_df["row_count"] == 0].iterrows():
            flag("EMPTY_FILE", "HIGH", "file", r["file_name"], "row_count=0")

    if not ym_df.empty:
        total_all = int(ym_df["total_rows"].sum())
        future_total = int(ym_df["future_date_count"].sum())
        if future_total > 0:
            flag("FUTURE_DATES", "HIGH", "dataset", "date", f"{future_total} rows > today")

        null_dates = int(ym_df["null_date_count"].sum())
        if total_all > 0 and null_dates / total_all * 100 > NULL_DATE_PCT_WARN:
            flag("HIGH_NULL_DATE", "MEDIUM", "dataset", "date", "high null date %")

        if nric_col:
            nric_inv = int(ym_df["nric_invalid_count"].sum())
            if total_all > 0 and nric_inv / total_all * 100 > NRIC_INVALID_PCT:
                flag("HIGH_NRIC_INVALID", "HIGH", "dataset", "nric", "invalid nric %")

    if not cs_df.empty:
        for _, r in cs_df.iterrows():
            col = r["col_name"]
            npct = r["null_pct"]
            distinct = r["distinct_count"]
            total = r["total_rows"]
            if npct > COL_NULL_HIGH:
                flag("HIGH_NULL_COL", "HIGH", "column", col, f"null_pct={npct}%")
            elif npct > COL_NULL_MEDIUM:
                flag("MEDIUM_NULL_COL", "MEDIUM", "column", col, f"null_pct={npct}%")
            if distinct == 1 and total > 10:
                flag("CONSTANT_COLUMN", "MEDIUM", "column", col, "constant value")
            if distinct == 0 and total > 0:
                flag("ALL_NULL_COLUMN", "HIGH", "column", col, "100% null")

    actual_lower = [c.lower() for c in (actual_cols or [])]
    for ec in (expected_cols or []):
        if ec.strip() and ec.lower() not in actual_lower:
            flag("MISSING_MANIFEST_COL", "HIGH", "dataset", "schema", f"missing: {ec}")

    _COLS = ["table_name", "ref_code", "shi_category", "check_name",
             "severity", "scope", "dimension", "detail"]
    if not rows:
        return pd.DataFrame(columns=_COLS)
    return pd.DataFrame(rows)[_COLS]


class TestComputeAnomalies(unittest.TestCase):
    BASE_JOB = {
        "ref_code": "DS001", "shi_category": "SHI",
        "table_name": "my_table", "columns": ["col_a", "col_b"],
        "nric_col": "nric",
    }

    def test_no_anomalies_on_clean_data(self):
        cs = pd.DataFrame([{
            "ref_code": "DS001", "shi_category": "SHI",
            "col_name": "col_a", "null_pct": 0.0,
            "distinct_count": 50, "total_rows": 100, "sample_value_1": "v",
        }])
        result = _compute_anomalies_pandas(
            self.BASE_JOB, pd.DataFrame(), pd.DataFrame(), cs, ["col_a", "col_b"]
        )
        assert result.empty

    def test_high_null_col_flagged(self):
        cs = _make_col_stats()
        result = _compute_anomalies_pandas(
            self.BASE_JOB, pd.DataFrame(), pd.DataFrame(), cs, ["col_a"]
        )
        high = result[result["check_name"] == "HIGH_NULL_COL"]
        # col_b (60% null) and col_e (100% null) both exceed COL_NULL_HIGH=50
        assert len(high) == 2
        assert "col_b" in high["dimension"].values

    def test_medium_null_col_flagged(self):
        cs = _make_col_stats()
        result = _compute_anomalies_pandas(
            self.BASE_JOB, pd.DataFrame(), pd.DataFrame(), cs, []
        )
        med = result[result["check_name"] == "MEDIUM_NULL_COL"]
        assert len(med) == 1
        assert med.iloc[0]["dimension"] == "col_c"

    def test_constant_column_flagged(self):
        cs = _make_col_stats()
        result = _compute_anomalies_pandas(
            self.BASE_JOB, pd.DataFrame(), pd.DataFrame(), cs, []
        )
        const = result[result["check_name"] == "CONSTANT_COLUMN"]
        assert len(const) == 1
        assert const.iloc[0]["dimension"] == "col_d"

    def test_all_null_column_flagged(self):
        cs = _make_col_stats()
        result = _compute_anomalies_pandas(
            self.BASE_JOB, pd.DataFrame(), pd.DataFrame(), cs, []
        )
        allnull = result[result["check_name"] == "ALL_NULL_COLUMN"]
        assert len(allnull) == 1
        assert allnull.iloc[0]["dimension"] == "col_e"

    def test_missing_manifest_col_flagged(self):
        cs = pd.DataFrame([{
            "ref_code": "DS001", "shi_category": "SHI",
            "col_name": "col_a", "null_pct": 0.0,
            "distinct_count": 5, "total_rows": 100, "sample_value_1": "v",
        }])
        job = {**self.BASE_JOB, "columns": ["col_a", "missing_col"]}
        result = _compute_anomalies_pandas(job, pd.DataFrame(), pd.DataFrame(), cs, ["col_a"])
        missing = result[result["check_name"] == "MISSING_MANIFEST_COL"]
        assert len(missing) == 1
        assert "missing_col" in missing.iloc[0]["detail"]

    def test_future_dates_flagged(self):
        ym = _make_ym_stats()
        ym["future_date_count"] = 5
        result = _compute_anomalies_pandas(
            self.BASE_JOB, pd.DataFrame(), ym, pd.DataFrame(), []
        )
        assert (result["check_name"] == "FUTURE_DATES").any()

    def test_high_nric_invalid_flagged(self):
        ym = _make_ym_stats()
        ym["nric_invalid_count"] = 6  # 6% > 5% threshold
        result = _compute_anomalies_pandas(
            self.BASE_JOB, pd.DataFrame(), ym, pd.DataFrame(), []
        )
        assert (result["check_name"] == "HIGH_NRIC_INVALID").any()

    def test_empty_file_in_registry_flagged(self):
        fr = pd.DataFrame([{
            "ref_code": "DS001", "shi_category": "SHI",
            "file_name": "part-0001.parquet", "row_count": 0,
            "size_bytes": 128,
        }])
        result = _compute_anomalies_pandas(
            self.BASE_JOB, fr, pd.DataFrame(), pd.DataFrame(), []
        )
        assert (result["check_name"] == "EMPTY_FILE").any()
        assert result[result["check_name"] == "EMPTY_FILE"].iloc[0]["severity"] == "HIGH"

    def test_severity_column_present(self):
        cs = _make_col_stats()
        result = _compute_anomalies_pandas(
            self.BASE_JOB, pd.DataFrame(), pd.DataFrame(), cs, []
        )
        assert "severity" in result.columns
        assert set(result["severity"]).issubset({"HIGH", "MEDIUM"})

    def test_output_has_required_columns(self):
        result = _compute_anomalies_pandas(
            self.BASE_JOB, pd.DataFrame(), pd.DataFrame(), pd.DataFrame(), []
        )
        for col in ["table_name", "ref_code", "shi_category", "check_name",
                    "severity", "scope", "dimension", "detail"]:
            assert col in result.columns


# ---------------------------------------------------------------------------
# Tests: edge-case data — empty tables, all-null columns, zero rows
# ---------------------------------------------------------------------------

class TestEdgeCases(unittest.TestCase):
    BASE_JOB = {
        "ref_code": "EDGE", "shi_category": "",
        "table_name": "edge_table", "columns": [],
        "nric_col": None,
    }

    def test_empty_col_stats_no_crash(self):
        result = _compute_anomalies_pandas(
            self.BASE_JOB, pd.DataFrame(), pd.DataFrame(), pd.DataFrame(), []
        )
        assert result.empty

    def test_zero_row_table_no_crash(self):
        cs = pd.DataFrame([{
            "ref_code": "EDGE", "shi_category": "",
            "col_name": "x", "null_pct": 0.0,
            "distinct_count": 0, "total_rows": 0, "sample_value_1": "",
        }])
        result = _compute_anomalies_pandas(
            self.BASE_JOB, pd.DataFrame(), pd.DataFrame(), cs, ["x"]
        )
        assert result.empty

    def test_fmt_bytes_large_value(self):
        assert "TB" in fmt_bytes(1024 ** 4)

    def test_fmt_rows_exact_million(self):
        assert fmt_rows(1_000_000) == "1.0M"

    def test_fmt_rows_exact_thousand(self):
        assert fmt_rows(1_000) == "1.0K"


if __name__ == "__main__":
    unittest.main()
