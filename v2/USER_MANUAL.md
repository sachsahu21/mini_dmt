# Trust Catalog Profiler — User Manual
**Version 2 | Last updated: June 2026**

---

## Table of Contents
1. [Overview](#overview)
2. [Prerequisites](#prerequisites)
3. [Step 1 — Configure the Notebook](#step-1--configure-the-notebook)
4. [Step 2 — Run the Notebook](#step-2--run-the-notebook)
5. [Report Reference](#report-reference)
6. [Step 3 — Configure the Dashboard](#step-3--configure-the-dashboard)
7. [Dashboard Walkthrough](#dashboard-walkthrough)
8. [Filters Guide](#filters-guide)
9. [Re-running Missing Datasets](#re-running-missing-datasets)
10. [Troubleshooting](#troubleshooting)

---

## Overview

The Trust Catalog Profiler scans your S3 datasets, profiles them, and detects data quality anomalies. It produces 6 CSV reports that are visualised in a Streamlit dashboard.

```
master_dataset_manifest.csv
        │
        ▼
trust_catalog_profiler.ipynb  (PySpark / EMR / Databricks)
        │
        ▼  writes to S3
┌───────────────────────────────────────────┐
│  s3://<bucket>/trust_catalog/runs/<DATE>/ │
│  ├── artifacts/                           │
│  │   ├── file_registry/  (parquet)        │
│  │   ├── yearmonth_stats/ (parquet)       │
│  │   ├── col_stats/      (parquet)        │
│  │   ├── anomalies/      (parquet)        │
│  │   └── _checkpoint/                    │
│  └── reports/                            │
│      ├── summary_YYYYMMDD.csv            │
│      ├── file_registry_YYYYMMDD.csv      │
│      ├── yearmonth_stats_YYYYMMDD.csv    │
│      ├── col_stats_YYYYMMDD.csv          │
│      ├── anomalies_YYYYMMDD.csv          │
│      └── pending_YYYYMMDD.csv            │
└───────────────────────────────────────────┘
        │
        ▼
streamlit_app.py  (reads from reports/)
```

---

## Prerequisites

| Requirement | Notes |
|---|---|
| Python 3.8+ | For the notebook and dashboard |
| PySpark 3.x | Notebook runs on EMR / Databricks / local Spark |
| `boto3` | AWS S3 access |
| `pandas`, `pyarrow` | Data processing |
| `streamlit` | Dashboard |
| `dateutil` | Month gap detection in notebook |
| `openpyxl` | Optional — for Excel download in dashboard |
| AWS credentials | Must have `s3:GetObject`, `s3:PutObject`, `s3:ListBucket` on your bucket |

Install dashboard dependencies:
```bash
pip install streamlit boto3 pandas pyarrow openpyxl
```

---

## Step 1 — Configure the Notebook

### 1a. Prepare `master_dataset_manifest.csv`

This CSV tells the profiler what to scan. Upload it to S3 before running.

| Column | Required | Description | Example |
|---|---|---|---|
| `ref_code` | ✅ | Unique identifier for each dataset | `CLIN_001` |
| `shi_category` | ✅ | SHI data classification | `Clinical` |
| `table_name` | ✅ | Human-readable table name | `Patient Encounters` |
| `s3_path` | ✅ | S3 prefix to the dataset (can have `/*/*` at end — auto-stripped) | `s3://bucket/data/encounters/` |
| `file_extension` | ✅ | `parquet` or `csv` | `parquet` |
| `date_col` | Optional | Column containing the primary date | `encounter_date` |
| `date_format` | Optional | Python strptime format of the date column | `%Y-%m-%d` |
| `nric_col` | Optional | Column containing NRIC / patient ID | `nric_hash` |
| `diag_col` | Optional | Column containing diagnosis codes | `icd_code` |
| `columns` | Optional | Comma-separated expected column list (for schema checks) | `id, name, date` |
| `minidc_category` | Optional | Category label shown in dashboard filters | `Emergency` |
| `l2_category` | Optional | Sub-category label | `Unscheduled Care` |
| `filename` | Optional | File name shown in dashboard | `encounters.parquet` |

**Date format examples:**

| Date looks like | `date_format` value |
|---|---|
| `2024-01-31` | `%Y-%m-%d` |
| `31/01/2024` | `%d/%m/%Y` |
| `01-31-2024` | `%m-%d-%Y` |
| `20240131` | `%Y%m%d` |
| `2024/01/31 10:30:00` | `%Y/%m/%d %H:%M:%S` |

### 1b. Edit Cell 1 in the Notebook

Open `trust_catalog_profiler.ipynb` and update **only Cell 1**:

```python
MANIFEST_S3 = "s3://your-bucket/config/master_dataset_manifest.csv"
BASE_PATH   = "s3://your-bucket/trust_catalog"
```

All other paths (`RUN_PATH`, `REPORT_PATH`, etc.) are derived automatically from `BASE_PATH` and today's date.

---

## Step 2 — Run the Notebook

Run cells **in order**:

| Cell | Name | Description |
|---|---|---|
| 1 | Config | Set S3 paths and thresholds |
| 2 | Imports + Spark | Start Spark session |
| 3 | S3 Utilities | Helper functions (S3 scan, read, write) |
| 4 | Manifest + Read | Load manifest, define dataset reader |
| 5 | File Registry | Function to list all files per dataset |
| 6 | Yearmonth Stats | Function to profile date distributions |
| 7 | Column Stats | Function to profile each column |
| 8 | Anomaly Detection | Function to flag data quality issues |
| 9 | Checkpoint Cleanup | Remove stale checkpoints before re-run |
| 10 | **Phase 1 — Scan** | Loops over all datasets, writes parquet artifacts |
| 11 | **Phase 2 — Aggregate** | Combines artifacts, builds summary + pending report |
| 12 | **Phase 3 — Export** | Writes 6 CSV files to `REPORT_PATH/` |

**Note on `_SUCCESS` files:** The scanner automatically skips Hadoop/Spark metadata files (`_SUCCESS`, `_committed`, etc.). They will never appear in the file registry or file counts.

**Note on checkpointing:** If Phase 1 fails halfway, re-run from Cell 9. It will delete stale checkpoints and only re-process failed datasets. Completed datasets are skipped automatically.

After Phase 3, the notebook prints the exact `REPORTS_PATH` to paste into the dashboard:
```
To view in the Streamlit dashboard set:
  REPORTS_PATH = "s3://your-bucket/trust_catalog/runs/20260604/reports"
```

---

## Report Reference

### 1. `summary.csv`
One row per dataset. The master report.

| Column | Description |
|---|---|
| `table_name` | Human-readable table name from manifest |
| `ref_code` | Dataset identifier |
| `shi_category` | SHI classification |
| `date_col` | Date column profiled |
| `date_format` | Format string used for date parsing |
| `date_min` | Earliest valid date found in the data |
| `date_max` | Latest valid date found in the data |
| `total_files` | Number of physical files |
| `total_rows` | Total row count across all files |
| `col_count` | Number of columns |
| `high_null_cols` | Columns with >50% nulls |
| `medium_null_cols` | Columns with 20–50% nulls |
| `anomaly_total` | Total anomaly flags raised |
| `anomaly_high` | HIGH severity anomaly count |
| `anomaly_medium` | MEDIUM severity anomaly count |
| `top_anomaly_checks` | Top 3 anomaly check names |
| `data_health` | **RED** (any HIGH), **AMBER** (any MEDIUM), **GREEN** (clean) |

### 2. `file_registry.csv`
One row per physical file. Used to audit file-level details.

| Column | Description |
|---|---|
| `table_name` | Table name from manifest |
| `ref_code` | Dataset identifier |
| `s3_path` | Full S3 URI of the file |
| `file_name` | Filename only |
| `size_bytes` | File size |
| `last_modified` | Last S3 modification timestamp |
| `partition_key` | Hive partition key (e.g. `year`) if detected |
| `partition_value` | Partition value (e.g. `2024`) |
| `row_count` | Row count in this file |
| `size_pct_of_dir` | This file's % share of total directory size |

### 3. `yearmonth_stats.csv`
One row per dataset × yearmonth partition. Used for trend analysis.

| Column | Description |
|---|---|
| `table_name` | Table name from manifest |
| `ref_code` | Dataset identifier |
| `yearmonth` | `YYYYMM` string, or `UNKNOWN` if date unparseable |
| `total_rows` | Row count for this yearmonth |
| `null_date_count` | Rows where date could not be parsed |
| `future_date_count` | Rows where parsed date is in the future |
| `date_mismatch_count` | Rows where date string exists but parsed to null |
| `is_date_gap` | `True` if this month is a gap in the timeline |
| `nric_null_count` | Rows with null NRIC |
| `nric_valid_count` | Rows with valid NRIC format |
| `nric_invalid_count` | Rows with non-null but invalid NRIC |
| `date_col` | Which column was used as the date column |
| `date_format` | Format string used to parse dates |
| `date_min` | Actual earliest parsed date (not yearmonth) |
| `date_max` | Actual latest parsed date (not yearmonth) |

> **Tip:** If `date_format` is empty or wrong, `yearmonth` will be `UNKNOWN` for all rows. Fix the format in the manifest and re-run.

### 4. `col_stats.csv`
One row per dataset × column.

| Column | Description |
|---|---|
| `table_name` | Table name from manifest |
| `col_name` | Column name |
| `col_dtype` | Spark data type |
| `total_rows` | Total rows in the dataset |
| `null_count` | Number of null values |
| `null_pct` | Percentage null |
| `distinct_count` | Approximate distinct value count |
| `min_value` / `max_value` | Min / max value as string |
| `sample_value_1` … `5` | Top 5 most frequent values |

### 5. `anomalies.csv`
One row per anomaly flag raised. Sorted HIGH first.

| Column | Description |
|---|---|
| `table_name` | Table name from manifest |
| `check_name` | Anomaly type (see table below) |
| `severity` | `HIGH` or `MEDIUM` |
| `scope` | `file`, `column`, or `dataset` |
| `dimension` | What was checked (e.g. `date`, `nric`, `schema`) |
| `detail` | Human-readable explanation |

**Anomaly check names:**

| Check | Severity | Meaning |
|---|---|---|
| `EMPTY_FILE` | HIGH | A file has 0 rows |
| `ALL_NULL_COLUMN` | HIGH | 100% null in a column |
| `HIGH_NULL_COL` | HIGH | Column has >50% nulls |
| `MISSING_MANIFEST_COL` | HIGH | Expected column absent from data |
| `STALE_DATA` | HIGH | Latest data is older than 60 days |
| `FUTURE_DATES` | HIGH | Rows with date in the future |
| `HIGH_NRIC_INVALID` | HIGH | >5% NRICs are invalid format |
| `DUPLICATE_PARTITION` | MEDIUM | Multiple files share the same partition value |
| `MEDIUM_NULL_COL` | MEDIUM | Column has 20–50% nulls |
| `CONSTANT_COLUMN` | MEDIUM | All rows have the same value |
| `HIGH_NULL_DATE` | MEDIUM | >10% rows have null/unparseable date |
| `DATE_GAP` | MEDIUM | Missing months in the timeline |
| `HIGH_NRIC_NULL` | MEDIUM | >20% NRICs are null |

### 6. `pending.csv`
One row per dataset. Shows what is missing.

| Column | Description |
|---|---|
| `table_name` | Table name from manifest |
| `has_file_registry` | `True` if file registry was generated |
| `has_yearmonth_stats` | `True` if yearmonth stats were generated |
| `has_col_stats` | `True` if column stats were generated |
| `anomaly_count` | Number of anomalies found (0 = clean, not missing) |
| `status` | `COMPLETE`, `PARTIAL`, or `NOT_RUN` |
| `missing_reports` | Comma-separated list of missing report types |
| `action` | What to do to fix it |

---

## Step 3 — Configure the Dashboard

Open `streamlit_app.py` and update the 3 constants at the top:

```python
MANIFEST_S3  = "s3://your-bucket/config/master_dataset_manifest.csv"
MINIDC_S3    = "s3://your-bucket/config/miniDC_v1_0.xlsx"
REPORTS_PATH = "s3://your-bucket/trust_catalog/runs/20260604/reports"
```

Then run:
```bash
streamlit run streamlit_app.py --server.port 8501
```

The dashboard loads all data automatically on startup. No refresh button needed.

---

## Dashboard Walkthrough

### Sidebar

The sidebar has cascading filters and a **✖ Clear** button to reset all filters.

When no filter is selected, **all data is shown**. Selecting a value narrows the data.

### Tab 1 — 📋 Summary

- **Top KPI row:** Datasets, Files, Rows, Columns, Size, Anomalies, RED/AMBER/GREEN counts
- **Health Distribution bar chart:** quick view of overall data health
- **Dataset Table:** full summary with colour-coded `data_health` column. Includes `date_format` and `date_min`/`date_max` so you can verify date parsing worked
- **Dataset Detail:** click any `ref_code` in the selectbox to see a deep-dive card
- **Download:** ZIP of all filtered CSVs, or a single Excel workbook

### Tab 2 — 📁 File Registry

- Bar chart of top 30 datasets by size
- Full file-level table with size, row count, last modified, partition info

### Tab 3 — 📅 Yearmonth Stats

- Select a dataset to see its date trend
- **Top info bar** shows the date column name, format used, earliest and latest date — confirms whether date parsing succeeded
- **Year-on-Year line chart:** rows by month, split by year (only for datasets with valid dates)
- **Full timeline bar chart:** includes UNKNOWN partition rows
- **Null Date % chart:** shows % of rows per month that couldn't be parsed

> **If date_format shows `—`:** the manifest is missing the `date_format` column for this dataset. Add it and re-run the notebook.

### Tab 4 — 🔢 Column Stats

- Select a dataset to see null % and distinct count charts per column
- Full table with sample values, min/max

### Tab 5 — 🚨 Anomalies

- Filter by severity (HIGH / MEDIUM) and check name
- Bar chart of anomaly counts by check type and severity
- Colour-coded table (red = HIGH, orange = MEDIUM)

### Tab 6 — ⏳ Pending

- RED / AMBER / GREEN counts of completeness status
- Toggle to show only incomplete datasets
- Table shows which reports are missing per dataset
- **Action column** tells you exactly what to re-run
- Copy-paste re-run instructions at the bottom

---

## Filters Guide

Filters are **cascading** — each filter narrows the options available in all filters below it.

```
Category
  └── Sub Category
        └── ref_code
              └── Table / Filename
                    └── SHI Category
                          └── Data Health
```

**Empty selection = show all data.** Only apply a filter if you want to narrow down.

**✖ Clear** resets all 6 filters at once and returns to the full unfiltered view.

**Example workflow:**
1. Select `Category = Emergency` → Sub Category shows only Emergency sub-categories
2. Select `Sub Category = Unscheduled Care` → ref_code shows only those datasets
3. Select `Data Health = RED` → see only RED datasets within that selection

---

## Re-running Missing Datasets

If the **Pending** tab shows datasets as `PARTIAL` or `NOT_RUN`:

```bash
# Option A — Automatic (recommended)
# Run Cell 9 in the notebook — it auto-deletes stale checkpoints
# Then re-run Cell 10 (Phase 1)

# Option B — Manual checkpoint delete via AWS CLI
aws s3 rm s3://<bucket>/trust_catalog/runs/<DATE>/artifacts/_checkpoint/<ref_code>|<shi_category>

# Option C — Re-run everything for a fresh run
# Change DAY in Cell 1 to today's date and run all cells
```

After re-running Phase 1, always re-run Phase 2 and Phase 3 to refresh the reports.

---

## Troubleshooting

| Problem | Likely Cause | Fix |
|---|---|---|
| Dashboard shows "Failed to load data" | `REPORTS_PATH` not updated or wrong AWS credentials | Update the 3 constants; check `aws s3 ls <REPORTS_PATH>/` works |
| `date_max` is empty in summary | Date column name or format is wrong in manifest | Fix `date_col` / `date_format` in manifest and re-run |
| All yearmonths show `UNKNOWN` | `date_col` is null or `date_format` is incorrect | Check the `date_col` column exists in your data with the right spelling |
| `_SUCCESS` files in file count | Old reports from before the fix | Re-run the notebook — they are now automatically excluded |
| Dataset shows as PARTIAL in Pending | Phase 1 was interrupted | Delete checkpoint and re-run Phase 1 |
| Category / Sub Category filters empty | Summary CSV is missing `miniDC_category` / `L2_category` columns | Add these columns to manifest, re-run notebook |
| Dashboard filters not cascading | Stale session state | Click **✖ Clear** to reset filters |
| Load notice: `ℹ️ Optional report not generated` | No anomalies / yearmonth stats for that dataset | Normal — means the dataset was clean or has no date column |
| `ℹ️ Manifest not loaded` | Wrong `MANIFEST_S3` path or missing permissions | Check the path and IAM permissions |
