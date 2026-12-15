"""
Run once to create trust_catalog_profiler.ipynb:
    python generate_notebook.py
"""
import json, os

OUT = os.path.join(os.path.dirname(__file__), "trust_catalog_profiler.ipynb")

def code_cell(src):
    
    lines  = src.strip("\n").split("\n")
    source = [l + "\n" for l in lines[:-1]] + [lines[-1]]
    return {"cell_type": "code", "execution_count": None,
            "metadata": {}, "outputs": [], "source": source}

def md_cell(src):
    lines  = src.strip("\n").split("\n")
    source = [l + "\n" for l in lines[:-1]] + [lines[-1]]
    return {"cell_type": "markdown", "metadata": {}, "source": source}

cells = []

# ── CELL 0 : markdown title ───────────────────────────────────────────────────
cells.append(md_cell(
"# Trust Catalog Profiler  v2\n"
"PySpark-based data profiling + anomaly detection for healthcare datasets on S3.\n\n"
"**Run order:** Cell 1 (config) → Cell 2 (imports) → Cell 3 (S3 utils) "
"→ Cell 4 (manifest) → Cell 5 (file registry) → Cell 6 (yearmonth stats) "
"→ Cell 7 (col stats) → Cell 8 (anomaly checks) "
"→ Cell 9 (cleanup) → Cell 10 (Phase 1 loop) → Cell 11 (Phase 2 aggregate) "
"→ Cell 12 (CSV export)"
))


# ── CELL 1 : CONFIG ───────────────────────────────────────────────────────────
CELL1 = r"""
# ===========================================================================
# CONFIGURATION  —  EDIT ONLY THIS CELL
# ===========================================================================
import datetime

DAY = datetime.date.today().strftime("%Y%m%d")

MANIFEST_S3 = "s3://your-bucket/config/master_dataset_manifest.csv"
BASE_PATH   = "s3://your-bucket/trust_catalog"

RUN_PATH        = f"{BASE_PATH}/runs/{DAY}"
ARTIFACT_PATH   = f"{RUN_PATH}/artifacts"
FILE_REG_PATH   = f"{ARTIFACT_PATH}/file_registry"
YM_PATH         = f"{ARTIFACT_PATH}/yearmonth_stats"
COL_PATH        = f"{ARTIFACT_PATH}/col_stats"
ANOM_PATH       = f"{ARTIFACT_PATH}/anomalies"
CHECKPOINT_PATH = f"{ARTIFACT_PATH}/_checkpoint"
REPORT_PATH     = f"{RUN_PATH}/reports"

# ── Anomaly thresholds (tune as needed) ─────────────────────
STALE_DAYS          = 60     # flag dataset if latest data older than this
NULL_DATE_PCT_WARN  = 10.0   # % null/unparseable dates → MEDIUM
NRIC_INVALID_PCT    = 5.0    # % invalid NRICs → HIGH
NRIC_NULL_PCT       = 20.0   # % null NRICs → MEDIUM
COL_NULL_HIGH       = 50.0   # % null in column → HIGH
COL_NULL_MEDIUM     = 20.0   # % null in column → MEDIUM

print(f"Run date  : {DAY}")
print(f"Manifest  : {MANIFEST_S3}")
print(f"Artifacts : {ARTIFACT_PATH}")
print(f"Reports   : {REPORT_PATH}")
"""
cells.append(code_cell(CELL1))

# ── CELL 2 : Imports + Spark ──────────────────────────────────────────────────
CELL2 = r"""
# ===========================================================================
# IMPORTS + SPARK
# ===========================================================================
import re, io, os, traceback
import boto3
import pandas as pd
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (SparkSession.builder
         .appName("TrustCatalogProfiler_v2")
         .config("spark.sql.parquet.compression.codec", "snappy")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")
# Must be set after session creation in most Spark environments.
# Ensures each dataset's date_symbols format is parsed consistently across
# Spark versions and silences PARSE_DATETIME_BY_NEW_PARSER warnings.
spark.conf.set("spark.sql.legacy.timeParserPolicy", "LEGACY")

# Scale shuffle partitions to the cluster: 4× executors, floored at 200.
# Hard-coding 200 is wasteful on small clusters and a bottleneck on large ones.
try:
    _n_exec = int(spark.conf.get("spark.executor.instances", "4"))
except Exception:
    _n_exec = 4
_shuffle_parts = max(200, 4 * _n_exec)
spark.conf.set("spark.sql.shuffle.partitions", str(_shuffle_parts))
print(f"shuffle.partitions set to {_shuffle_parts} ({_n_exec} executor(s) × 4)")

s3_client = boto3.client("s3")
print(f"Spark {spark.version} ready.")
"""
cells.append(code_cell(CELL2))

# ── CELL 3 : S3 Utilities ─────────────────────────────────────────────────────
CELL3 = r"""
# ===========================================================================
# S3 UTILITIES
# ===========================================================================

def parse_s3_uri(uri):
    uri = uri.strip()
    assert uri.startswith("s3://"), f"Not an S3 URI: {uri}"
    parts = uri[5:].split("/", 1)
    return parts[0], (parts[1] if len(parts) > 1 else "")

def s3_folder_scan(s3_prefix):
    bucket, prefix = parse_s3_uri(s3_prefix)
    # strip trailing globs/slashes (e.g. "path/to/data/*/*") before using as S3 list prefix
    prefix = prefix.rstrip("*/") + "/"
    paginator = s3_client.get_paginator("list_objects_v2")
    files = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            k = obj["Key"]
            fname = k.split("/")[-1]
            # skip directory markers and Hadoop/Spark metadata files (_SUCCESS, _committed, etc.)
            if k.endswith("/") or fname.startswith("_") or fname.startswith("."):
                continue
            files.append({
                "s3_path":       f"s3://{bucket}/{k}",
                "size_bytes":    obj["Size"],
                "last_modified": obj["LastModified"].strftime("%Y-%m-%d %H:%M:%S"),
            })
    return files

def check_checkpoint(ref_code, shi_category):
    bucket, base_key = parse_s3_uri(CHECKPOINT_PATH)
    key = f"{base_key}/{ref_code}|{shi_category}"
    try:
        s3_client.head_object(Bucket=bucket, Key=key)
        return True
    except Exception:
        return False

def write_checkpoint(ref_code, shi_category):
    bucket, base_key = parse_s3_uri(CHECKPOINT_PATH)
    key = f"{base_key}/{ref_code}|{shi_category}"
    s3_client.put_object(Bucket=bucket, Key=key, Body=b"", ServerSideEncryption="AES256")

def write_parquet_to_s3(pdf, s3_path):
    bucket, key = parse_s3_uri(s3_path)
    buf = io.BytesIO()
    pdf.to_parquet(buf, index=False, engine="pyarrow")
    buf.seek(0)
    s3_client.put_object(
        Bucket=bucket, Key=key, Body=buf.getvalue(),
        ServerSideEncryption="AES256",
    )

def read_all_parquets_from_s3(s3_prefix):
    files = s3_folder_scan(s3_prefix)
    paths = [f["s3_path"] for f in files if f["s3_path"].endswith(".parquet")]
    if not paths:
        return pd.DataFrame()
    frames = []
    for p in paths:
        bucket, key = parse_s3_uri(p)
        obj = s3_client.get_object(Bucket=bucket, Key=key)
        frames.append(pd.read_parquet(io.BytesIO(obj["Body"].read())))
    return pd.concat(frames, ignore_index=True)

def upload_file_to_s3(local_path, s3_path):
    bucket, key = parse_s3_uri(s3_path)
    s3_client.upload_file(local_path, bucket, key)

print("S3 utilities loaded.")
"""
cells.append(code_cell(CELL3))

# ── CELL 4 : Manifest + Read ──────────────────────────────────────────────────
CELL4 = r"""
# ===========================================================================
# MANIFEST + READ UTILITIES
# ===========================================================================

def python_to_java_date_fmt(py_fmt):
    mapping = {
        "%Y": "yyyy", "%y": "yy",
        "%m": "MM",   "%d": "dd",
        "%H": "HH",   "%M": "mm",
        "%S": "ss",   "%f": "SSSSSS",
    }
    java_fmt = py_fmt
    for py, java in mapping.items():
        java_fmt = java_fmt.replace(py, java)
    return java_fmt

_REQUIRED_MANIFEST_COLS = {"s3_path"}   # ref_code / dc_code resolved below

def load_manifest():
    bucket, key = parse_s3_uri(MANIFEST_S3)
    obj = s3_client.get_object(Bucket=bucket, Key=key)
    raw = pd.read_csv(io.BytesIO(obj["Body"].read()))
    raw.columns = [c.strip().lower().replace(" ", "_") for c in raw.columns]

    # ── Schema validation ─────────────────────────────────────────────────────
    missing_required = _REQUIRED_MANIFEST_COLS - set(raw.columns)
    if missing_required:
        raise ValueError(
            f"Manifest is missing required column(s): {sorted(missing_required)}. "
            f"Columns found: {sorted(raw.columns.tolist())}"
        )
    has_ref = "ref_code" in raw.columns or "dc_code" in raw.columns
    if not has_ref:
        raise ValueError(
            "Manifest must have a 'ref_code' (or 'dc_code') column. "
            f"Columns found: {sorted(raw.columns.tolist())}"
        )

    # ── Drop rows that would produce unusable jobs ────────────────────────────
    empty_path = raw["s3_path"].isna() | (raw["s3_path"].astype(str).str.strip() == "")
    if empty_path.any():
        print(f"[WARN] Skipping {int(empty_path.sum())} manifest row(s) with empty s3_path")
        raw = raw[~empty_path].reset_index(drop=True)

    ref_col = "ref_code" if "ref_code" in raw.columns else "dc_code"
    empty_ref = raw[ref_col].isna() | (raw[ref_col].astype(str).str.strip().isin(["", "nan"]))
    if empty_ref.any():
        print(f"[WARN] Skipping {int(empty_ref.sum())} manifest row(s) with empty {ref_col}")
        raw = raw[~empty_ref].reset_index(drop=True)

    if raw.empty:
        raise ValueError("Manifest contains no valid rows after filtering empty ref_code/s3_path.")

    def g(row, *cols):
        for c in cols:
            v = str(row.get(c, "")).strip()
            if v and v.lower() != "nan":
                return v
        return None

    jobs = []
    for _, row in raw.iterrows():
        raw_paths = str(row.get("s3_path", "")).strip()
        paths     = [p.strip() for p in re.split(r"[\n,]+", raw_paths) if p.strip()]
        raw_cols  = str(row.get("columns", "")).strip()
        col_list  = [c.strip() for c in re.split(r"[\n,]+", raw_cols) if c.strip()]
        for path in paths:
            jobs.append({
                "ref_code":       g(row, "ref_code", "dc_code") or "",
                "shi_category":   g(row, "shi_category") or "",
                "table_name":     g(row, "table_name", "table") or "",
                "category":        g(row, "minidc_category", "miniDC_category", "category") or "",
                "sub_category":    g(row, "l2_category", "L2_category", "sub_category") or "",
                "s3_path":        path,
                "columns":        col_list,
                "date_col":       g(row, "date_col", "date_column"),
                # date_symbols is the canonical column name in master_file_manifest;
                # also accept date_format / date_fmt as aliases for older manifests
                "date_format":    g(row, "date_symbols", "date_format", "date_fmt", "dateformat"),
                "nric_col":       g(row, "nric_col", "nric_column"),
                "diag_col":       g(row, "diag_col", "diagnosis_col"),
                "file_extension": (g(row, "file_extension") or "parquet").lower(),
            })
    print(f"Manifest loaded: {len(jobs)} dataset(s)")
    return jobs

def read_dataset(job):
    if job["file_extension"] == "csv":
        df = (spark.read
              .option("header", "true")
              .option("inferSchema", "true")
              .csv(job["s3_path"]))
    else:
        df = spark.read.parquet(job["s3_path"])
    renamed = {c: c.strip() for c in df.columns}
    for old, new in renamed.items():
        if old != new:
            df = df.withColumnRenamed(old, new)
    return df, df.columns

print("Manifest utilities loaded.")
"""
cells.append(code_cell(CELL4))

# ── CELL 5 : File Registry ────────────────────────────────────────────────────
CELL5 = r"""
# ===========================================================================
# FILE REGISTRY
# _SUCCESS and hidden files are already excluded by s3_folder_scan
# ===========================================================================

RE_HIVE       = re.compile(r'([^/=]+)=([^/]+)')
RE_UNDERSCORE = re.compile(r'^([a-zA-Z_]+)_(\d{6,8})$')
# Matches dt_datafile in either format:
#   dt_datafile=20260101   (hive-style)
#   dt_datafile_20260101   (underscore-style)
RE_DT_HIVE  = re.compile(r'^dt_datafile=(\d{6,8})$',  re.IGNORECASE)
RE_DT_UNDER = re.compile(r'^dt_datafile_(\d{6,8})$',  re.IGNORECASE)

def _extract_partition(s3_path):
    parts = s3_path.split('/')

    # Priority 1: look for dt_datafile in any path segment (both formats)
    for part in parts:
        m = RE_DT_HIVE.match(part)
        if m:
            return 'dt_datafile', m.group(1)
        m = RE_DT_UNDER.match(part)
        if m:
            return 'dt_datafile', m.group(1)

    # Priority 2: generic hive-style  key=value
    for part in parts:
        m = RE_HIVE.match(part)
        if m:
            return m.group(1), m.group(2)

    # Priority 3: underscore-style  name_YYYYMMDD in filename or parent dir
    for candidate in (parts[-1].rsplit('.', 1)[0], parts[-2] if len(parts) >= 2 else ''):
        m = RE_UNDERSCORE.match(candidate)
        if m:
            return m.group(1), m.group(2)

    return '', ''

def compute_file_registry(job):
    ref_code     = job['ref_code']
    shi_category = job['shi_category']
    table_name   = job.get('table_name', '')
    s3_prefix    = job['s3_path']

    boto_files = s3_folder_scan(s3_prefix)
    if not boto_files:
        print(f'  [WARN] No files at {s3_prefix}')
        return pd.DataFrame()

    total_bytes = sum(f['size_bytes'] for f in boto_files)
    boto_df     = pd.DataFrame(boto_files)
    boto_df['file_name'] = boto_df['s3_path'].apply(lambda x: x.split('/')[-1])

    if job['file_extension'] == 'csv':
        sdf = (spark.read.option('header', 'true')
               .option('inferSchema', 'true').csv(s3_prefix))
    else:
        sdf = spark.read.parquet(s3_prefix)

    row_counts = (sdf
                  .withColumn('_path', F.input_file_name())
                  .groupBy('_path')
                  .agg(F.count('*').alias('row_count'))
                  .toPandas()
                  .rename(columns={'_path': 's3_path'}))

    merged = boto_df.merge(row_counts, on='s3_path', how='left')
    merged['row_count'] = merged['row_count'].fillna(0).astype(int)

    parts = merged['s3_path'].apply(
        lambda p: pd.Series(_extract_partition(p),
                            index=['partition_key', 'partition_value']))
    merged = pd.concat([merged, parts], axis=1)

    merged['size_MB']        = (merged['size_bytes'] / 1024 / 1024).round(2)
    merged['size_pct_of_dir'] = (
        (merged['size_bytes'] / total_bytes * 100).round(2) if total_bytes > 0 else 0.0
    )
    merged.insert(0, 'table_name',   table_name)
    merged.insert(1, 'ref_code',     ref_code)
    merged.insert(2, 'shi_category', shi_category)

    return merged[[
        'table_name', 'ref_code', 'shi_category', 's3_path', 'file_name',
        'size_MB', 'last_modified', 'partition_key', 'partition_value',
        'row_count', 'size_pct_of_dir',
    ]]

print('File registry function loaded.')
"""
cells.append(code_cell(CELL5))

# ── CELL 6 : Yearmonth Stats ──────────────────────────────────────────────────
CELL6 = r"""
# ===========================================================================
# YEARMONTH STATS
# Includes date_col, date_format, and global date_min/date_max so the
# dashboard can display the format used and show accurate date ranges
# even when yearmonth parsing fails.
# ===========================================================================

NRIC_REGEX = r"^[A-Za-z0-9]{64}$"

def compute_yearmonth_stats(job, df):
    ref_code     = job['ref_code']
    shi_category = job['shi_category']
    table_name   = job.get('table_name', '')
    date_col     = job['date_col']
    date_fmt     = job['date_format']
    nric_col     = job['nric_col']
    today_str    = datetime.now().strftime('%Y-%m-%d')

    if date_col and date_col in df.columns:
        java_fmt = python_to_java_date_fmt(date_fmt) if date_fmt else 'yyyy-MM-dd'
        df = (df
              .withColumn('_parsed_date',
                          F.to_date(F.col(date_col).cast('string'), java_fmt))
              .withColumn('_yearmonth',
                          F.date_format(F.col('_parsed_date'), 'yyyyMM')))
        has_date = True
    else:
        if date_col:
            print(f"[WARN] date_col='{date_col}' not found in dataset schema — "
                  f"yearmonth will be set to UNKNOWN. Available columns: {list(df.columns)[:20]}")
        else:
            print(f"[INFO] No date_col configured for ref_code='{ref_code}' — yearmonth set to UNKNOWN")
        df = (df.withColumn('_yearmonth',   F.lit('UNKNOWN'))
                .withColumn('_parsed_date', F.lit(None).cast('date')))
        has_date = False

    if has_date:
        df = (df
              .withColumn('_null_date',
                          F.col('_parsed_date').isNull().cast('int'))
              .withColumn('_future_date',
                          (F.col('_parsed_date') > F.lit(today_str)).cast('int'))
              .withColumn('_date_mismatch',
                          (F.col('_parsed_date').isNull() &
                           F.col(date_col).isNotNull()).cast('int')))
    else:
        df = (df.withColumn('_null_date',     F.lit(0))
                .withColumn('_future_date',   F.lit(0))
                .withColumn('_date_mismatch', F.lit(0)))

    if nric_col and nric_col in df.columns:
        df = (df
              .withColumn('_nric_null',
                          F.col(nric_col).isNull().cast('int'))
              .withColumn('_nric_valid',
                          (F.col(nric_col).isNotNull() &
                           F.col(nric_col).rlike(NRIC_REGEX)).cast('int'))
              .withColumn('_nric_invalid',
                          (F.col(nric_col).isNotNull() &
                           ~F.col(nric_col).rlike(NRIC_REGEX)).cast('int')))
    else:
        df = (df.withColumn('_nric_null',    F.lit(0))
                .withColumn('_nric_valid',   F.lit(0))
                .withColumn('_nric_invalid', F.lit(0)))

    # cache before multi-pass aggregation
    df.cache()

    agg_df = (df
              .groupBy('_yearmonth')
              .agg(
                  F.count('*').alias('total_rows'),
                  F.sum('_null_date').alias('null_date_count'),
                  F.sum('_future_date').alias('future_date_count'),
                  F.sum('_date_mismatch').alias('date_mismatch_count'),
                  F.sum('_nric_null').alias('nric_null_count'),
                  F.sum('_nric_valid').alias('nric_valid_count'),
                  F.sum('_nric_invalid').alias('nric_invalid_count'),
              )
              .orderBy('_yearmonth')
              .toPandas())
    agg_df.rename(columns={'_yearmonth': 'yearmonth'}, inplace=True)

    # global date range — computed from actual parsed dates, not yearmonth strings
    # stored as yyyymmdd (no dashes) for consistency with yearmonth format
    date_range_row = df.select(
        F.min('_parsed_date').cast('string').alias('d_min'),
        F.max('_parsed_date').cast('string').alias('d_max'),
    ).collect()[0]

    df.unpersist()

    def _to_yyyymmdd(s):
        return s.replace('-', '') if s else None

    valid_ym = sorted([ym for ym in agg_df['yearmonth'].tolist()
                       if ym not in ('UNKNOWN', None, '') and str(ym) != 'nan'])
    gap_set = set()
    if len(valid_ym) >= 2:
        try:
            from dateutil.relativedelta import relativedelta
            cur = datetime.strptime(valid_ym[0], '%Y%m')
            end = datetime.strptime(valid_ym[-1], '%Y%m')
            while cur <= end:
                ym = cur.strftime('%Y%m')
                if ym not in valid_ym:
                    gap_set.add(ym)
                cur += relativedelta(months=1)
        except Exception:
            pass

    agg_df['is_date_gap'] = agg_df['yearmonth'].apply(lambda ym: ym in gap_set)

    # attach metadata columns — makes dashboard display and summary join easier
    agg_df['date_col']    = date_col or ''
    agg_df['date_format'] = date_fmt or ''
    agg_df['date_min']    = _to_yyyymmdd(date_range_row['d_min'])
    agg_df['date_max']    = _to_yyyymmdd(date_range_row['d_max'])

    agg_df.insert(0, 'table_name',   table_name)
    agg_df.insert(1, 'ref_code',     ref_code)
    agg_df.insert(2, 'shi_category', shi_category)

    return agg_df[[
        'table_name', 'ref_code', 'shi_category', 'yearmonth', 'total_rows',
        'null_date_count', 'future_date_count', 'date_mismatch_count', 'is_date_gap',
        'nric_null_count', 'nric_valid_count', 'nric_invalid_count',
        'date_col', 'date_format', 'date_min', 'date_max',
    ]]

print('Yearmonth stats function loaded.')
"""
cells.append(code_cell(CELL6))

# ── CELL 7 : Column Stats ─────────────────────────────────────────────────────
CELL7 = r"""
# ===========================================================================
# COLUMN STATS
# Two Spark jobs total regardless of column count:
#   Job 1 — single agg pass for null/distinct/min/max across ALL columns
#   Job 2 — one capped sample collect to pandas; top-5 computed locally
# Previously: N+1 Spark jobs (N = number of columns).
# ===========================================================================

# Max rows to pull to the driver for top-5 sample computation.
# Keeps memory bounded on wide/large tables; top-5 remains a best-effort estimate.
_COL_STATS_SAMPLE_ROWS = 200_000

def compute_col_stats(job, df):
    ref_code     = job['ref_code']
    shi_category = job['shi_category']
    table_name   = job.get('table_name', '')
    col_names    = df.columns
    total_rows   = df.count()

    # ── Job 1: single aggregation for null, distinct, min, max ───────────────
    agg_exprs = []
    for i, c in enumerate(col_names):
        safe = f'`{c}`'
        agg_exprs += [
            F.count(F.when(F.col(safe).isNull(), 1)).alias(f'_nn_{i}'),
            F.approx_count_distinct(F.col(safe)).alias(f'_dc_{i}'),
            F.min(F.col(safe).cast('string')).alias(f'_mn_{i}'),
            F.max(F.col(safe).cast('string')).alias(f'_mx_{i}'),
        ]

    df.cache()
    agg_row = df.agg(*agg_exprs).collect()[0]

    # ── Job 2: one sample collect → top-5 per column computed in pandas ──────
    if total_rows > 0:
        sample_df = df.limit(_COL_STATS_SAMPLE_ROWS) if total_rows > _COL_STATS_SAMPLE_ROWS else df
        sample_pdf = sample_df.select(
            *[F.col(f'`{c}`').cast('string').alias(c) for c in col_names]
        ).toPandas()
        top5_map = {
            c: sample_pdf[c].dropna().value_counts().head(5).index.tolist()
            for c in col_names
        }
    else:
        top5_map = {}

    rows = []
    for i, c in enumerate(col_names):
        null_count     = int(agg_row[f'_nn_{i}'] or 0)
        distinct_count = int(agg_row[f'_dc_{i}'] or 0)
        min_val        = agg_row[f'_mn_{i}']
        max_val        = agg_row[f'_mx_{i}']
        null_pct       = round(null_count / total_rows * 100, 2) if total_rows > 0 else 0.0
        dtype          = str(df.schema[c].dataType)

        top5 = top5_map.get(c, [])
        top5 += [''] * (5 - len(top5))

        rows.append({
            'table_name':     table_name,
            'ref_code':       ref_code,
            'shi_category':   shi_category,
            'col_name':       c,
            'col_dtype':      dtype,
            'total_rows':     total_rows,
            'null_count':     null_count,
            'null_pct':       null_pct,
            'distinct_count': distinct_count,
            'min_value':      str(min_val) if min_val is not None else '',
            'max_value':      str(max_val) if max_val is not None else '',
            'sample_value_1': top5[0],
            'sample_value_2': top5[1],
            'sample_value_3': top5[2],
            'sample_value_4': top5[3],
            'sample_value_5': top5[4],
        })

    df.unpersist()
    return pd.DataFrame(rows)

print('Column stats function loaded.')
"""
cells.append(code_cell(CELL7))

# ── CELL 8 : Anomaly Detection ────────────────────────────────────────────────
CELL8 = r"""
# ===========================================================================
# ANOMALY DETECTION
# Checks run against already-computed artifacts (no extra Spark reads).
# Severity:  HIGH = data trust broken / immediate action
#            MEDIUM = degraded quality / investigate
# ===========================================================================

_ANOM_COLS = ['table_name', 'ref_code', 'shi_category', 'check_name',
              'severity', 'scope', 'dimension', 'detail']

def compute_anomalies(job, fr_df, ym_df, cs_df, actual_cols):
    ref_code      = job['ref_code']
    shi_category  = job['shi_category']
    table_name    = job.get('table_name', '')
    expected_cols = job['columns']
    nric_col      = job['nric_col']
    rows = []

    def flag(check_name, severity, scope, dimension, detail):
        rows.append({
            'table_name':   table_name,
            'ref_code':     ref_code,
            'shi_category': shi_category,
            'check_name':   check_name,
            'severity':     severity,
            'scope':        scope,
            'dimension':    dimension,
            'detail':       detail,
        })

    # ── File Registry checks ──────────────────────────────────
    if not fr_df.empty:
        # Empty files
        for _, r in fr_df[fr_df['row_count'] == 0].iterrows():
            flag('EMPTY_FILE', 'HIGH', 'file', r['file_name'],
                 f"row_count=0  size={r['size_bytes']} bytes")

        # Duplicate partition values
        pv_col = fr_df[fr_df['partition_value'] != '']
        if not pv_col.empty:
            for pv, grp in pv_col.groupby('partition_value'):
                if len(grp) > 1:
                    flag('DUPLICATE_PARTITION', 'MEDIUM', 'file', str(pv),
                         f"{len(grp)} files share partition_value={pv}")

    # ── Yearmonth Stats checks ────────────────────────────────
    if not ym_df.empty:
        total_all   = int(ym_df['total_rows'].sum())
        valid_ym_df = ym_df[ym_df['yearmonth'] != 'UNKNOWN']

        # Future dates
        future_total = int(ym_df['future_date_count'].sum())
        if future_total > 0:
            flag('FUTURE_DATES', 'HIGH', 'dataset', 'date',
                 f"{future_total} rows have date > today")

        # High null date rate
        null_dates = int(ym_df['null_date_count'].sum())
        if total_all > 0:
            nd_pct = null_dates / total_all * 100
            if nd_pct > NULL_DATE_PCT_WARN:
                flag('HIGH_NULL_DATE', 'MEDIUM', 'dataset', 'date',
                     f"{round(nd_pct,1)}% rows have null/unparseable date (threshold={NULL_DATE_PCT_WARN}%)")

        # Date gaps
        gap_yms = ym_df[ym_df['is_date_gap'] == True]['yearmonth'].tolist()
        if gap_yms:
            sample = ', '.join(sorted(gap_yms)[:5])
            flag('DATE_GAP', 'MEDIUM', 'dataset', 'date',
                 f"{len(gap_yms)} missing month(s) e.g. {sample}")

        # NRIC checks
        if nric_col:
            nric_inv  = int(ym_df['nric_invalid_count'].sum())
            nric_null = int(ym_df['nric_null_count'].sum())
            if total_all > 0:
                inv_pct  = nric_inv  / total_all * 100
                null_pct = nric_null / total_all * 100
                if inv_pct > NRIC_INVALID_PCT:
                    flag('HIGH_NRIC_INVALID', 'HIGH', 'dataset', 'nric',
                         f"{round(inv_pct,1)}% NRICs are invalid (threshold={NRIC_INVALID_PCT}%)")
                if null_pct > NRIC_NULL_PCT:
                    flag('HIGH_NRIC_NULL', 'MEDIUM', 'dataset', 'nric',
                         f"{round(null_pct,1)}% NRICs are null (threshold={NRIC_NULL_PCT}%)")

    # ── Column Stats checks ───────────────────────────────────
    if not cs_df.empty:
        for _, r in cs_df.iterrows():
            col      = r['col_name']
            npct     = r['null_pct']
            distinct = r['distinct_count']
            total    = r['total_rows']

            if npct > COL_NULL_HIGH:
                flag('HIGH_NULL_COL', 'HIGH', 'column', col,
                     f"null_pct={npct}%  (threshold={COL_NULL_HIGH}%)")
            elif npct > COL_NULL_MEDIUM:
                flag('MEDIUM_NULL_COL', 'MEDIUM', 'column', col,
                     f"null_pct={npct}%  (threshold={COL_NULL_MEDIUM}%)")

            if distinct == 1 and total > 10:
                flag('CONSTANT_COLUMN', 'MEDIUM', 'column', col,
                     f"all {total} rows have same value: {r['sample_value_1']}")

            if distinct == 0 and total > 0:
                flag('ALL_NULL_COLUMN', 'HIGH', 'column', col,
                     f"100% null across {total} rows")

    # ── Schema checks ─────────────────────────────────────────
    actual_lower = [c.lower() for c in (actual_cols or [])]
    for ec in (expected_cols or []):
        if ec.strip() and ec.lower() not in actual_lower:
            flag('MISSING_MANIFEST_COL', 'HIGH', 'dataset', 'schema',
                 f"column '{ec}' listed in manifest but absent from data")

    if not rows:
        return pd.DataFrame(columns=_ANOM_COLS)
    return pd.DataFrame(rows)[_ANOM_COLS]

print('Anomaly detection function loaded.')
"""
cells.append(code_cell(CELL8))

# ── CELL 9 : Stale Checkpoint Cleanup ────────────────────────────────────────
CELL9_CLEANUP = r"""
# ===========================================================================
# STALE CHECKPOINT CLEANUP
# Deletes checkpoints where file_registry parquet is missing so those
# datasets are re-scanned on the next run.  Safe to re-run at any time.
# ===========================================================================

def delete_checkpoint(ref_code, shi_category):
    bucket, base_key = parse_s3_uri(CHECKPOINT_PATH)
    key = f"{base_key}/{ref_code}|{shi_category}"
    s3_client.delete_object(Bucket=bucket, Key=key)

def file_registry_parquet_exists(ref_code, shi_category):
    safe_key = f"{ref_code}__{shi_category}"
    bucket, base_key = parse_s3_uri(FILE_REG_PATH)
    key = f"{base_key}/{safe_key}.parquet"
    try:
        s3_client.head_object(Bucket=bucket, Key=key)
        return True
    except Exception:
        return False

def list_all_checkpoints():
    bucket, base_key = parse_s3_uri(CHECKPOINT_PATH)
    prefix = base_key.rstrip("/") + "/"
    paginator = s3_client.get_paginator("list_objects_v2")
    keys = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            k = obj["Key"]
            name = k[len(prefix):]
            if "|" in name:
                rc, shi = name.split("|", 1)
                keys.append((rc.strip(), shi.strip()))
    return keys

print("Scanning checkpoints for stale entries ...")
checkpoints = list_all_checkpoints()
print(f"  Found {len(checkpoints)} checkpoint(s)")

stale, ok = [], []
for rc, shi in checkpoints:
    if file_registry_parquet_exists(rc, shi):
        ok.append(f"{rc}|{shi}")
    else:
        stale.append((rc, shi))

print(f"  OK (file_registry present): {len(ok)}")
print(f"  Stale (file_registry missing): {len(stale)}")

if stale:
    print("\nDeleting stale checkpoints:")
    for rc, shi in stale:
        delete_checkpoint(rc, shi)
        print(f"  Deleted: {rc}|{shi}")
    print(f"\n{len(stale)} stale checkpoint(s) removed — these datasets will be re-scanned.")
else:
    print("\nAll checkpoints are clean — nothing to delete.")
"""
cells.append(code_cell(CELL9_CLEANUP))

# ── CELL 10 : Phase 1 Main Loop ──────────────────────────────────────────────
CELL10 = r"""
# ===========================================================================
# PHASE 1 — Per-dataset scan  (checkpoint / resume on failure)
# ===========================================================================

job_list = load_manifest()
errors   = []

for idx, job in enumerate(job_list):
    ref_code     = job['ref_code']
    shi_category = job['shi_category']
    table_name   = job.get('table_name', ref_code)
    safe_key     = f"{ref_code}__{shi_category}"

    print(f"\n[{idx+1}/{len(job_list)}] {ref_code} | {shi_category} | {table_name}")

    if check_checkpoint(ref_code, shi_category):
        print('  SKIP — checkpoint found.')
        continue

    try:
        print(f"  Reading: {job['s3_path']}")
        df, actual_cols = read_dataset(job)

        print('  File registry ...')
        fr_df = compute_file_registry(job)
        if not fr_df.empty:
            write_parquet_to_s3(fr_df, f"{FILE_REG_PATH}/{safe_key}.parquet")
        else:
            raise RuntimeError(f"compute_file_registry returned empty — check s3_path: {job['s3_path']}")

        print('  Yearmonth stats ...')
        ym_df = compute_yearmonth_stats(job, df)
        if not ym_df.empty:
            write_parquet_to_s3(ym_df, f"{YM_PATH}/{safe_key}.parquet")

        print('  Column stats ...')
        cs_df = compute_col_stats(job, df)
        if not cs_df.empty:
            write_parquet_to_s3(cs_df, f"{COL_PATH}/{safe_key}.parquet")

        print('  Anomaly checks ...')
        an_df = compute_anomalies(job, fr_df, ym_df, cs_df, actual_cols)
        write_parquet_to_s3(an_df, f"{ANOM_PATH}/{safe_key}.parquet")
        n_high = len(an_df[an_df['severity'] == 'HIGH']) if not an_df.empty else 0
        n_med  = len(an_df[an_df['severity'] == 'MEDIUM']) if not an_df.empty else 0
        print(f"    {len(an_df)} anomalies: {n_high} HIGH / {n_med} MEDIUM")

        # checkpoint LAST — only written when ALL artifacts succeed
        write_checkpoint(ref_code, shi_category)
        print('  DONE.')

    except Exception as e:
        tb = traceback.format_exc()
        errors.append({'key': f"{ref_code}|{shi_category}", 'error': str(e), 'tb': tb})
        print(f'  ERROR: {e}')
        print(tb)

print(f"\n{'='*60}")
print(f"Phase 1 complete. {len(job_list)} datasets, {len(errors)} error(s).")
if errors:
    print('\nFailed:')
    for e in errors:
        print(f"  {e['key']}: {e['error']}")

# ── Audit log — one JSON record per run, written to REPORT_PATH ──────────────
import json as _json
_audit = {
    "run_date":            DAY,
    "phase":               1,
    "manifest_s3":         MANIFEST_S3,
    "datasets_total":      len(job_list),
    "datasets_errors":     len(errors),
    "datasets_succeeded":  len(job_list) - len(errors),
    "failed_keys":         [e["key"] for e in errors],
}
try:
    _audit_bucket, _audit_base = parse_s3_uri(REPORT_PATH)
    _audit_key = f"{_audit_base}/audit_phase1_{DAY}.json"
    s3_client.put_object(
        Bucket=_audit_bucket,
        Key=_audit_key,
        Body=_json.dumps(_audit, indent=2).encode(),
        ServerSideEncryption="AES256",
    )
    print(f"Audit log written: s3://{_audit_bucket}/{_audit_key}")
except Exception as _ae:
    print(f"[WARN] Could not write audit log: {_ae}")
"""
cells.append(code_cell(CELL10))

# ── CELL 11 : Phase 2 Aggregate ───────────────────────────────────────────────
CELL11 = r"""
# ===========================================================================
# PHASE 2 — Aggregate artifacts into combined reports
# ===========================================================================

print('Reading artifacts ...')
fr_all = read_all_parquets_from_s3(FILE_REG_PATH)
ym_all = read_all_parquets_from_s3(YM_PATH)
cs_all = read_all_parquets_from_s3(COL_PATH)
an_all = read_all_parquets_from_s3(ANOM_PATH)
print(f'  file_registry   : {len(fr_all)} rows')
print(f'  yearmonth_stats : {len(ym_all)} rows')
print(f'  col_stats       : {len(cs_all)} rows')
print(f'  anomalies       : {len(an_all)} rows')

def build_summary(job_list, fr_all, ym_all, cs_all, an_all):
    rows = []
    for job in job_list:
        rc         = job['ref_code']
        shi        = job['shi_category']
        table_name = job.get('table_name', '')

        def sub(df):
            if df is None or df.empty:
                return pd.DataFrame()
            rc_s  = str(rc).strip()
            shi_s = str(shi).strip()
            return df[
                (df['ref_code'].astype(str).str.strip()     == rc_s) &
                (df['shi_category'].astype(str).str.strip() == shi_s)
            ]

        fr = sub(fr_all)
        ym = sub(ym_all)
        cs = sub(cs_all)
        an = sub(an_all)

        # date_min / date_max — prefer new global columns from yearmonth_stats;
        # fall back to max/min of yearmonth string (backward compat with old runs)
        date_min = ''
        date_max = ''
        if not ym.empty:
            if 'date_min' in ym.columns:
                dm_vals = ym['date_min'].dropna()
                date_min = str(dm_vals.iloc[0]) if not dm_vals.empty else ''
            if 'date_max' in ym.columns:
                dm_vals = ym['date_max'].dropna()
                date_max = str(dm_vals.iloc[0]) if not dm_vals.empty else ''
            # fallback: yearmonth string min/max
            if not date_min or date_min == 'nan':
                ym_dated = ym[ym['yearmonth'].notna() & (ym['yearmonth'] != 'UNKNOWN')]
                date_min = ym_dated['yearmonth'].min() if not ym_dated.empty else ''
            if not date_max or date_max == 'nan':
                ym_dated = ym[ym['yearmonth'].notna() & (ym['yearmonth'] != 'UNKNOWN')]
                date_max = ym_dated['yearmonth'].max() if not ym_dated.empty else ''

        # date_format from yearmonth_stats metadata column (if available)
        date_format_used = ''
        if not ym.empty and 'date_format' in ym.columns:
            df_vals = ym['date_format'].dropna()
            date_format_used = str(df_vals.iloc[0]) if not df_vals.empty else ''
        if not date_format_used:
            date_format_used = job.get('date_format') or ''

        total_rows    = int(ym['total_rows'].sum())              if not ym.empty    else 0
        total_files   = len(fr)
        total_size    = round(float(fr['size_MB'].sum()), 2)    if not fr.empty    else 0.0
        null_dates    = int(ym['null_date_count'].sum())         if not ym.empty    else 0
        future_dates  = int(ym['future_date_count'].sum())       if not ym.empty    else 0
        nric_valid    = int(ym['nric_valid_count'].sum())        if not ym.empty    else 0
        nric_invalid  = int(ym['nric_invalid_count'].sum())      if not ym.empty    else 0
        latest_upd    = fr['last_modified'].max()                if not fr.empty    else ''

        high_null_cols = int((cs['null_pct'] > COL_NULL_HIGH).sum())   if not cs.empty else 0
        med_null_cols  = int(((cs['null_pct'] > COL_NULL_MEDIUM) &
                               (cs['null_pct'] <= COL_NULL_HIGH)).sum()) if not cs.empty else 0
        col_count      = len(cs)

        n_high   = int((an['severity'] == 'HIGH').sum())   if not an.empty else 0
        n_medium = int((an['severity'] == 'MEDIUM').sum()) if not an.empty else 0
        n_total  = len(an)
        top_checks = (', '.join(an['check_name'].value_counts().head(3).index.tolist())
                      if not an.empty else '')
        health = 'RED' if n_high > 0 else ('AMBER' if n_medium > 0 else 'GREEN')

        rows.append({
            'table_name':          table_name,
            'ref_code':            rc,
            'shi_category':        shi,
            'category':            job.get('category', ''),
            'sub_category':        job.get('sub_category', ''),
            's3_path':             job['s3_path'],
            'file_extension':      job['file_extension'],
            'date_col':            job['date_col'] or '',
            'date_format':         date_format_used,
            'nric_col':            job['nric_col'] or '',
            'diag_col':            job['diag_col'] or '',
            'total_files':         total_files,
            'size_MB':             total_size,
            'total_rows':          total_rows,
            'col_count':           col_count,
            'date_min':            date_min,
            'date_max':            date_max,
            'null_date_count':     null_dates,
            'future_date_count':   future_dates,
            'nric_valid_count':    nric_valid,
            'nric_invalid_count':  nric_invalid,
            'high_null_cols':      high_null_cols,
            'medium_null_cols':    med_null_cols,
            'latest_file_update':  latest_upd,
            'anomaly_total':       n_total,
            'anomaly_high':        n_high,
            'anomaly_medium':      n_medium,
            'top_anomaly_checks':  top_checks,
            'data_health':         health,
        })
    return pd.DataFrame(rows)

summary_df = build_summary(job_list, fr_all, ym_all, cs_all, an_all)
print(f'Summary: {len(summary_df)} datasets')

health_counts = summary_df['data_health'].value_counts().to_dict() if not summary_df.empty else {}
print(f"Health — GREEN:{health_counts.get('GREEN',0)}  AMBER:{health_counts.get('AMBER',0)}  RED:{health_counts.get('RED',0)}")

# ── Pending Report — shows which datasets need to be re-run ─────────────────
def build_pending(job_list, fr_all, ym_all, cs_all, an_all):
    pending_rows = []
    for job in job_list:
        rc         = job['ref_code']
        shi        = job['shi_category']
        table_name = job.get('table_name', '')

        def row_count(df):
            if df is None or df.empty:
                return 0
            rc_s  = str(rc).strip()
            shi_s = str(shi).strip()
            return len(df[
                (df['ref_code'].astype(str).str.strip()     == rc_s) &
                (df['shi_category'].astype(str).str.strip() == shi_s)
            ])

        has_fr  = row_count(fr_all)  > 0
        has_ym  = row_count(ym_all)  > 0
        has_cs  = row_count(cs_all)  > 0
        # anomalies: 0 rows is valid (no anomalies found), so treat as complete if fr/ym/cs exist
        has_an  = has_fr and has_ym and has_cs
        anom_ct = row_count(an_all)

        missing = []
        if not has_fr: missing.append('file_registry')
        if not has_ym: missing.append('yearmonth_stats')
        if not has_cs: missing.append('col_stats')

        if not missing:
            status = 'COMPLETE'
            action = 'OK — all reports generated'
        elif has_fr or has_ym or has_cs:
            status = 'PARTIAL'
            action = f'Re-run notebook — delete checkpoint for {rc}|{shi} first'
        else:
            status = 'NOT_RUN'
            action = 'Run notebook Phase 1 for this dataset'

        pending_rows.append({
            'table_name':          table_name,
            'ref_code':            rc,
            'shi_category':        shi,
            's3_path':             job['s3_path'],
            'has_file_registry':   has_fr,
            'has_yearmonth_stats': has_ym,
            'has_col_stats':       has_cs,
            'anomaly_count':       anom_ct,
            'status':              status,
            'missing_reports':     ', '.join(missing) if missing else '',
            'action':              action,
        })
    return pd.DataFrame(pending_rows)

pending_df = build_pending(job_list, fr_all, ym_all, cs_all, an_all)
complete_ct  = (pending_df['status'] == 'COMPLETE').sum()  if not pending_df.empty else 0
partial_ct   = (pending_df['status'] == 'PARTIAL').sum()   if not pending_df.empty else 0
notrun_ct    = (pending_df['status'] == 'NOT_RUN').sum()   if not pending_df.empty else 0
print(f"Pending — COMPLETE:{complete_ct}  PARTIAL:{partial_ct}  NOT_RUN:{notrun_ct}")

for pdf, name in [(summary_df, 'summary'),
                  (fr_all,     'file_registry'),
                  (ym_all,     'yearmonth_stats'),
                  (cs_all,     'col_stats'),
                  (an_all,     'anomalies'),
                  (pending_df, 'pending')]:
    if pdf is not None and not pdf.empty:
        write_parquet_to_s3(pdf, f"{REPORT_PATH}/{name}.parquet")
        print(f'  {name}.parquet written')

print('Phase 2 complete.')
"""
cells.append(code_cell(CELL11))

# ── CELL 12 : CSV Report Export ───────────────────────────────────────────────
CELL12 = r"""
# ===========================================================================
# PHASE 3 — CSV Report Export
# 6 CSVs written to S3 under REPORT_PATH/
# ===========================================================================

def write_csv_to_s3(df, s3_uri):
    if df is None:
        df = pd.DataFrame()
    buf = io.BytesIO()
    df.to_csv(buf, index=False)
    buf.seek(0)
    bucket, key = parse_s3_uri(s3_uri)
    s3_client.put_object(
        Bucket=bucket, Key=key, Body=buf.getvalue(),
        ServerSideEncryption="AES256",
    )
    print(f"  Uploaded: {s3_uri}  ({len(df)} rows)")

# sort anomalies HIGH first
_an = an_all.copy() if not an_all.empty else pd.DataFrame(columns=[
    'table_name', 'ref_code', 'shi_category', 'check_name',
    'severity', 'scope', 'dimension', 'detail',
])
if not _an.empty and 'severity' in _an.columns:
    _an['_sort'] = _an['severity'].map({'HIGH': 0, 'MEDIUM': 1}).fillna(2)
    _an = _an.sort_values(['_sort', 'ref_code', 'shi_category']).drop(columns=['_sort'])

# sort pending — NOT_RUN first, then PARTIAL, then COMPLETE
_pending = pending_df.copy() if not pending_df.empty else pd.DataFrame()
if not _pending.empty and 'status' in _pending.columns:
    _pending['_sort'] = _pending['status'].map({'NOT_RUN': 0, 'PARTIAL': 1, 'COMPLETE': 2}).fillna(3)
    _pending = _pending.sort_values(['_sort', 'ref_code']).drop(columns=['_sort'])

reports = {
    'summary':         summary_df,
    'file_registry':   fr_all,
    'yearmonth_stats': ym_all,
    'col_stats':       cs_all,
    'anomalies':       _an,
    'pending':         _pending,
}

print("Writing CSV reports to S3...")
for name, df in reports.items():
    s3_path = f"{REPORT_PATH}/{name}_{DAY}.csv"
    write_csv_to_s3(df if df is not None else pd.DataFrame(), s3_path)

print(f"\nAll reports written to: {REPORT_PATH}/")
print(f"\nTo view in the Streamlit dashboard set:")
print(f"  REPORTS_PATH = \"{REPORT_PATH}\"")
"""
cells.append(code_cell(CELL12))

# ─────────────────────────────────────────────────────────────────────────────
# Write notebook
# ─────────────────────────────────────────────────────────────────────────────
nb = {
    "nbformat":       4,
    "nbformat_minor": 5,
    "metadata": {
        "kernelspec": {
            "display_name": "Python 3 (ipykernel)",
            "language":     "python",
            "name":         "python3",
        },
        "language_info": {"name": "python", "version": "3.8.0"},
    },
    "cells": cells,
}

with open(OUT, "w", encoding="utf-8") as fh:
    json.dump(nb, fh, indent=1, ensure_ascii=False)

size_kb = os.path.getsize(OUT) // 1024
print(f"Written: {OUT}  ({size_kb} KB)")
