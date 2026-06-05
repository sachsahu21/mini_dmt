"""
manifest_reader.py — load and validate master_dataset_manifest.xlsx.

Responsibilities:
  - Read the Excel file into a normalised DataFrame.
  - Rename columns to internal snake_case names.
  - Validate required columns are present.
  - Coerce types and fill optional columns with safe defaults.
  - Expose a typed namedtuple / dataclass per row for downstream consumers.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

import pandas as pd

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Column aliases — maps every known header variant to the internal name
# ---------------------------------------------------------------------------
_COL_ALIASES: dict[str, str] = {
    # ref_code
    "DC Code":              "ref_code",
    "dc code":              "ref_code",
    "ref_code":             "ref_code",
    # table_name
    "table_name":           "table_name",
    "Table Name":           "table_name",
    # s3_path
    "S3 Path":              "s3_path",
    "s3_path":              "s3_path",
    "S3Path":               "s3_path",
    # shi_category
    "shi_category":         "shi_category",
    "SHI Category":         "shi_category",
    # file_extension
    "file_extension":       "file_extension",
    "File Extension":       "file_extension",
    "extension":            "file_extension",
    # nric_col
    "nric_col":             "nric_col",
    "NRIC Col":             "nric_col",
    "nric col":             "nric_col",
    # normalized_nric_col
    "normalized_nric_col":  "normalized_nric_col",
    "Normalized NRIC Col":  "normalized_nric_col",
    # diag_col
    "diag_col":             "diag_col",
    "Diag Col":             "diag_col",
    "diagnosis_col":        "diag_col",
    # date_col
    "date_col":             "date_col",
    "Date Col":             "date_col",
    # date_symbols
    "date_symbols":         "date_symbols",
    "Date Symbols":         "date_symbols",
    "date_format":          "date_symbols",
}

# Columns that must be present after aliasing
_REQUIRED_COLS = {"ref_code", "s3_path", "file_extension"}

# Columns that are optional — filled with empty string when absent
_OPTIONAL_STR_COLS = {
    "table_name",
    "shi_category",
    "nric_col",
    "normalized_nric_col",
    "diag_col",
    "date_col",
    "date_symbols",
}


# ---------------------------------------------------------------------------
# Dataclass for a single manifest row
# ---------------------------------------------------------------------------
@dataclass
class ManifestRow:
    ref_code:             str
    s3_path:              str
    file_extension:       str
    table_name:           str = ""
    shi_category:         str = ""       # "shi" | "nonshi" | ""
    nric_col:             str = ""
    normalized_nric_col:  str = ""
    diag_col:             str = ""
    date_col:             str = ""
    date_symbols:         str = ""

    # Derived at load time
    bucket:               str = field(default="", init=False)
    prefix:               str = field(default="", init=False)

    def __post_init__(self):
        self.file_extension = self.file_extension.lower().lstrip(".")
        self.shi_category   = (self.shi_category or "").strip().lower()
        self._parse_s3_path()

    def _parse_s3_path(self) -> None:
        from urllib.parse import urlparse
        raw = (self.s3_path or "").strip()
        if not raw:
            return
        if raw.startswith("s3://"):
            parsed = urlparse(raw)
            self.bucket = parsed.netloc
            self.prefix = parsed.path.lstrip("/")
        else:
            # Treat bare "bucket/prefix/..." format
            parts = raw.lstrip("/").split("/", 1)
            self.bucket = parts[0]
            self.prefix = parts[1] if len(parts) > 1 else ""

    @property
    def has_nric(self) -> bool:
        return bool(self.nric_col)

    @property
    def has_date(self) -> bool:
        return bool(self.date_col)

    @property
    def has_diag(self) -> bool:
        return bool(self.diag_col)

    @property
    def is_partitioned_hint(self) -> bool:
        """Manifest doesn't know partition layout; this is determined by s3_scanner."""
        return False


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

class ManifestValidationError(Exception):
    """Raised when the manifest is structurally invalid."""


def load_manifest(
    path: str | Path,
    ref_code_filter: Optional[list[str]] = None,
) -> tuple[pd.DataFrame, list[ManifestRow]]:
    """
    Load and validate the master dataset manifest.

    Parameters
    ----------
    path             : path to the .xlsx file
    ref_code_filter  : if given, only rows whose ref_code is in this list are returned

    Returns
    -------
    raw_df   : normalised DataFrame (all internal column names)
    rows     : list of ManifestRow dataclasses, one per raw row
    """
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(f"Manifest not found: {path}")

    logger.info("Loading manifest: %s", path)
    raw = pd.read_excel(path, dtype=str)

    # Strip whitespace from column headers
    raw.columns = [c.strip() for c in raw.columns]

    # Rename columns using alias table
    rename_map = {c: _COL_ALIASES[c] for c in raw.columns if c in _COL_ALIASES}
    raw = raw.rename(columns=rename_map)

    # Validate required columns exist after renaming
    missing = _REQUIRED_COLS - set(raw.columns)
    if missing:
        raise ManifestValidationError(
            f"Manifest is missing required columns: {sorted(missing)}\n"
            f"Found columns: {sorted(raw.columns.tolist())}"
        )

    # Fill optional columns that aren't present at all
    for col in _OPTIONAL_STR_COLS:
        if col not in raw.columns:
            raw[col] = ""

    # Normalise string columns: strip whitespace, replace NaN with ""
    str_cols = list(_REQUIRED_COLS | _OPTIONAL_STR_COLS)
    for col in str_cols:
        raw[col] = raw[col].fillna("").astype(str).str.strip()

    # Drop completely empty rows (no ref_code and no s3_path)
    raw = raw[(raw["ref_code"] != "") | (raw["s3_path"] != "")].copy()
    raw = raw.reset_index(drop=True)

    if raw.empty:
        raise ManifestValidationError("Manifest contains no usable rows after cleaning.")

    # Apply ref_code filter
    if ref_code_filter:
        raw = raw[raw["ref_code"].isin(ref_code_filter)].copy()
        if raw.empty:
            raise ManifestValidationError(
                f"No manifest rows match ref_code filter: {ref_code_filter}"
            )

    # Validate file_extension values
    bad_ext = raw[~raw["file_extension"].str.lower().str.lstrip(".").isin({"csv", "parquet"})]
    if not bad_ext.empty:
        for _, row in bad_ext.iterrows():
            logger.warning(
                "Unknown file_extension '%s' for ref_code '%s' — will attempt detection",
                row["file_extension"],
                row["ref_code"],
            )

    # Warn on missing s3_paths
    no_path = raw[raw["s3_path"] == ""]
    if not no_path.empty:
        for _, row in no_path.iterrows():
            logger.warning("ref_code '%s' has no s3_path — will be flagged in reconciliation", row["ref_code"])

    # Build dataclass list
    rows: list[ManifestRow] = []
    for _, r in raw.iterrows():
        rows.append(
            ManifestRow(
                ref_code            = r["ref_code"],
                s3_path             = r["s3_path"],
                file_extension      = r["file_extension"],
                table_name          = r.get("table_name", ""),
                shi_category        = r.get("shi_category", ""),
                nric_col            = r.get("nric_col", ""),
                normalized_nric_col = r.get("normalized_nric_col", ""),
                diag_col            = r.get("diag_col", ""),
                date_col            = r.get("date_col", ""),
                date_symbols        = r.get("date_symbols", ""),
            )
        )

    logger.info("Loaded %d manifest rows (%d unique ref_codes)", len(rows), raw["ref_code"].nunique())
    return raw, rows


def manifest_to_inventory_df(rows: list[ManifestRow]) -> pd.DataFrame:
    """
    Convert the list of ManifestRow objects to a flat DataFrame
    (used as the base for Sheet 1 before S3 sizes are merged in).
    """
    records = [
        {
            "ref_code":       r.ref_code,
            "table_name":     r.table_name,
            "shi_category":   r.shi_category,
            "s3_path":        r.s3_path,
            "file_extension": r.file_extension,
        }
        for r in rows
    ]
    return pd.DataFrame(records)
