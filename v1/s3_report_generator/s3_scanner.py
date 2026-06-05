"""
s3_scanner.py — S3 listing, partition detection, file reads, and reconciliation.

Responsibilities:
  - Build and cache boto3 sessions / S3 clients.
  - List all objects under a given S3 prefix.
  - Detect whether a prefix is partitioned (dt_datafile=YYYY-MM-DD/) or flat.
  - Read CSV / Parquet files from S3 into DataFrames.
  - Generate Sheet 1 (dataset_inventory) and Sheet 2 (manifest_vs_s3_reconciliation).
  - Provide a ScanResult container that downstream profilers consume.
"""
from __future__ import annotations

import io
import logging
import re
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import datetime
from typing import Iterator, Optional

import boto3
import pandas as pd

from manifest_reader import ManifestRow

logger = logging.getLogger(__name__)

# Pattern that identifies a Hive-style date partition folder
_PARTITION_RE = re.compile(r"dt_datafile=(\d{4}-\d{2}-\d{2})")

# How many S3 list pages to walk (each page = up to 1000 objects)
_LIST_PAGE_SIZE = 1000

# Thread-local boto3 client cache
_thread_local = threading.local()


# ---------------------------------------------------------------------------
# S3 client factory
# ---------------------------------------------------------------------------

def _get_s3_client(profile: Optional[str], region: str) -> "boto3.client":
    """Return a per-thread cached S3 client."""
    if not hasattr(_thread_local, "s3"):
        session = boto3.Session(profile_name=profile, region_name=region)
        _thread_local.s3 = session.client("s3")
    return _thread_local.s3


# ---------------------------------------------------------------------------
# Data containers
# ---------------------------------------------------------------------------

@dataclass
class S3Object:
    key:           str
    size_bytes:    int
    last_modified: datetime
    bucket:        str

    @property
    def size_mb(self) -> float:
        return self.size_bytes / (1024 * 1024)

    @property
    def filename(self) -> str:
        return self.key.rsplit("/", 1)[-1]

    @property
    def partition_key(self) -> str:
        """Return the dt_datafile=YYYY-MM-DD segment, or 'none'."""
        m = _PARTITION_RE.search(self.key)
        return m.group(0) if m else "none"

    @property
    def partition_date(self) -> Optional[str]:
        """Return YYYY-MM-DD from partition_key, or None."""
        m = _PARTITION_RE.search(self.key)
        return m.group(1) if m else None


@dataclass
class PartitionInfo:
    partition_type: str            # "partitioned" | "flat"
    partition_dates: list[str]     # ["2024-01", "2024-02", ...] YYYYMM, partitioned only
    objects: list[S3Object]        # all objects under the prefix


@dataclass
class ScanResult:
    """All S3 information collected for one ManifestRow."""
    row:            ManifestRow
    exists:         bool
    objects:        list[S3Object]    = field(default_factory=list)
    partition_info: Optional[PartitionInfo] = None
    ext_match:      bool              = True
    issue_type:     str               = "ok"   # ok | missing_in_s3 | wrong_format | extra_in_s3
    error:          Optional[str]     = None

    @property
    def total_size_mb(self) -> float:
        return sum(o.size_mb for o in self.objects)

    @property
    def file_count(self) -> int:
        return len(self.objects)

    @property
    def last_modified(self) -> Optional[datetime]:
        if not self.objects:
            return None
        return max(o.last_modified for o in self.objects)


# ---------------------------------------------------------------------------
# Core S3 listing
# ---------------------------------------------------------------------------

def list_objects(
    s3_client,
    bucket: str,
    prefix: str,
) -> list[S3Object]:
    """
    Return all S3Object entries under bucket/prefix (recursive).
    Skips 'directory' pseudo-objects (keys ending with /).
    """
    objects: list[S3Object] = []
    paginator = s3_client.get_paginator("list_objects_v2")

    for page in paginator.paginate(Bucket=bucket, Prefix=prefix, PaginationConfig={"PageSize": _LIST_PAGE_SIZE}):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith("/"):
                continue
            objects.append(
                S3Object(
                    key           = key,
                    size_bytes    = obj["Size"],
                    last_modified = obj["LastModified"].replace(tzinfo=None),
                    bucket        = bucket,
                )
            )
    return objects


def prefix_exists(s3_client, bucket: str, prefix: str) -> bool:
    """Return True if at least one object exists under bucket/prefix."""
    resp = s3_client.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
    return bool(resp.get("Contents"))


# ---------------------------------------------------------------------------
# Partition detection
# ---------------------------------------------------------------------------

def detect_partition_type(
    s3_client,
    bucket: str,
    prefix: str,
    objects: Optional[list[S3Object]] = None,
) -> PartitionInfo:
    """
    Determine whether a prefix uses Hive-style date partitions.

    Logic
    -----
    If any object key under the prefix contains a segment matching
    dt_datafile=YYYY-MM-DD, the prefix is "partitioned".
    Otherwise it is "flat".

    For partitioned prefixes, partition_dates is the sorted unique list
    of YYYYMM strings derived from folder names — no file reads needed.
    """
    if objects is None:
        objects = list_objects(s3_client, bucket, prefix)

    seen_ym: set[str] = set()
    is_partitioned = False

    for obj in objects:
        date_str = obj.partition_date
        if date_str:
            is_partitioned = True
            # Convert YYYY-MM-DD → YYYYMM
            ym = date_str[:7].replace("-", "")
            seen_ym.add(ym)

    return PartitionInfo(
        partition_type  = "partitioned" if is_partitioned else "flat",
        partition_dates = sorted(seen_ym),
        objects         = objects,
    )


# ---------------------------------------------------------------------------
# File reading
# ---------------------------------------------------------------------------

def read_s3_file(
    s3_client,
    bucket: str,
    key: str,
    extension: str,
    columns: Optional[list[str]] = None,
    sample_rows: int = 100_000,
) -> pd.DataFrame:
    """
    Read a single CSV or Parquet file from S3 into a DataFrame.

    Parameters
    ----------
    columns    : if given and extension is 'parquet', only these columns are loaded (pruning)
    sample_rows: max rows for CSV reads (ignored for parquet — use caller-side sampling)
    """
    obj   = s3_client.get_object(Bucket=bucket, Key=key)
    body  = obj["Body"].read()
    ext   = extension.lower().lstrip(".")

    if ext == "parquet":
        kwargs: dict = {"engine": "pyarrow"}
        if columns:
            kwargs["columns"] = columns
        return pd.read_parquet(io.BytesIO(body), **kwargs)

    elif ext == "csv":
        return pd.read_csv(io.BytesIO(body), nrows=sample_rows, low_memory=False)

    else:
        raise ValueError(f"Unsupported file extension: {extension!r}")


def sample_objects(
    objects: list[S3Object],
    deep_scan: bool,
    sample_n: int = 3,
) -> list[S3Object]:
    """Return the objects to read: all if deep_scan, else up to sample_n (by recency)."""
    if deep_scan:
        return objects
    sorted_objs = sorted(objects, key=lambda o: o.last_modified, reverse=True)
    return sorted_objs[:sample_n]


# ---------------------------------------------------------------------------
# Per-row scanning
# ---------------------------------------------------------------------------

def _scan_one(
    row: ManifestRow,
    profile: Optional[str],
    region: str,
    deep_scan: bool,
) -> ScanResult:
    """Scan a single manifest row and return a ScanResult."""
    s3 = _get_s3_client(profile, region)

    if not row.bucket or not row.prefix:
        return ScanResult(
            row        = row,
            exists     = False,
            issue_type = "missing_in_s3",
            error      = "Could not parse bucket/prefix from s3_path",
        )

    try:
        exists = prefix_exists(s3, row.bucket, row.prefix)
    except Exception as exc:
        logger.error("prefix_exists failed for %s: %s", row.s3_path, exc)
        return ScanResult(row=row, exists=False, issue_type="missing_in_s3", error=str(exc))

    if not exists:
        return ScanResult(row=row, exists=False, issue_type="missing_in_s3")

    try:
        objects = list_objects(s3, row.bucket, row.prefix)
    except Exception as exc:
        logger.error("list_objects failed for %s: %s", row.s3_path, exc)
        return ScanResult(row=row, exists=True, issue_type="ok", error=str(exc))

    # Check extension consistency
    declared_ext  = row.file_extension.lower()
    actual_exts   = {o.filename.rsplit(".", 1)[-1].lower() for o in objects if "." in o.filename}
    ext_match     = declared_ext in actual_exts if actual_exts else True
    issue_type    = "ok" if ext_match else "wrong_format"

    partition_info = detect_partition_type(s3, row.bucket, row.prefix, objects)

    return ScanResult(
        row            = row,
        exists         = True,
        objects        = objects,
        partition_info = partition_info,
        ext_match      = ext_match,
        issue_type     = issue_type,
    )


# ---------------------------------------------------------------------------
# Batch scanning (parallelised)
# ---------------------------------------------------------------------------

def scan_all(
    rows: list[ManifestRow],
    profile: Optional[str],
    region: str,
    deep_scan: bool = False,
    max_workers: int = 8,
) -> list[ScanResult]:
    """
    Scan all manifest rows in parallel and return a list of ScanResult objects.
    Errors are logged and surfaced in ScanResult.error rather than raised.
    """
    results: list[ScanResult] = [None] * len(rows)  # type: ignore[list-item]

    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        future_to_idx = {
            pool.submit(_scan_one, row, profile, region, deep_scan): idx
            for idx, row in enumerate(rows)
        }
        for future in as_completed(future_to_idx):
            idx = future_to_idx[future]
            try:
                results[idx] = future.result()
            except Exception as exc:
                logger.error("Unexpected error scanning row %d: %s", idx, exc)
                results[idx] = ScanResult(
                    row        = rows[idx],
                    exists     = False,
                    issue_type = "missing_in_s3",
                    error      = str(exc),
                )

    return results


# ---------------------------------------------------------------------------
# Sheet 1 — dataset_inventory
# ---------------------------------------------------------------------------

def build_dataset_inventory(scan_results: list[ScanResult]) -> pd.DataFrame:
    """
    One row per ref_code + shi_category + s3_path.
    Columns: ref_code, table_name, shi_category, s3_path, file_extension,
             file_count, total_size_mb, last_modified.
    """
    records = []
    for sr in scan_results:
        records.append({
            "ref_code":       sr.row.ref_code,
            "table_name":     sr.row.table_name,
            "shi_category":   sr.row.shi_category,
            "s3_path":        sr.row.s3_path,
            "file_extension": sr.row.file_extension,
            "file_count":     sr.file_count,
            "total_size_mb":  round(sr.total_size_mb, 3),
            "last_modified":  sr.last_modified,
        })
    return pd.DataFrame(records)


# ---------------------------------------------------------------------------
# Sheet 2 — manifest_vs_s3_reconciliation
# ---------------------------------------------------------------------------

def build_manifest_reconciliation(scan_results: list[ScanResult]) -> pd.DataFrame:
    """
    Compare every manifest row against actual S3 state.
    Columns: ref_code, shi_category, manifest_path, path_exists_s3,
             ext_match, issue_type.
    """
    records = []
    for sr in scan_results:
        records.append({
            "ref_code":      sr.row.ref_code,
            "shi_category":  sr.row.shi_category,
            "manifest_path": sr.row.s3_path,
            "path_exists_s3": sr.exists,
            "ext_match":      sr.ext_match,
            "issue_type":     sr.issue_type,
        })
    return pd.DataFrame(records)


# ---------------------------------------------------------------------------
# Helpers used by profiler modules
# ---------------------------------------------------------------------------

def iter_readable_objects(
    scan_result: ScanResult,
    deep_scan: bool,
) -> Iterator[S3Object]:
    """
    Yield S3Object entries that should be read for profiling.
    Respects deep_scan flag and skips results with no objects or scan errors.
    """
    if not scan_result.exists or not scan_result.objects:
        return
    for obj in sample_objects(scan_result.objects, deep_scan=deep_scan):
        yield obj
