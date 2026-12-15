"""
Trust Catalog Profiler — Streamlit Dashboard
Run:  streamlit run streamlit_app.py --server.port 8501 --server.address 0.0.0.0
"""

import io
import logging
import os
from typing import Optional
import boto3
import pandas as pd
import streamlit as st

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s — %(message)s")
_log = logging.getLogger("trust_catalog")

# ══════════════════════════════════════════════════════════════════════════════
# CONFIGURATION
# Set these as environment variables (or Streamlit secrets) rather than editing
# this file directly.  Env-var names match the keys shown below.
# Falls back to the placeholder strings when no env var is found.
# ══════════════════════════════════════════════════════════════════════════════
MANIFEST_S3  = os.environ.get("MANIFEST_S3",  "s3://your-bucket/config/master_dataset_manifest.csv")
MINIDC_S3    = os.environ.get("MINIDC_S3",    "s3://your-bucket/config/miniDC_v1_0.xlsx")
REPORTS_PATH = os.environ.get("REPORTS_PATH", "s3://your-bucket/trust_catalog/runs/20260406/reports")
# ══════════════════════════════════════════════════════════════════════════════

st.set_page_config(
    page_title="Trust Catalog Profiler",
    page_icon="🏥",
    layout="wide",
    initial_sidebar_state="expanded",
)


@st.cache_resource(show_spinner=False)
def _check_aws_credentials():
    """Validate AWS credentials once at startup. Returns (ok, identity_or_error_str)."""
    try:
        identity = boto3.client("sts").get_caller_identity()
        return True, identity.get("Arn", "unknown")
    except Exception as exc:
        return False, str(exc)


_creds_ok, _creds_info = _check_aws_credentials()
if not _creds_ok:
    st.error(
        f"**AWS credentials not valid.** The dashboard cannot reach S3.\n\n"
        f"Error: `{_creds_info}`\n\n"
        "Set `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / `AWS_PROFILE` "
        "and restart the app."
    )
    st.stop()


# ── helpers ───────────────────────────────────────────────────────────────────
def s3_parts(uri):
    path = uri.replace("s3://", "")
    bucket, _, key = path.partition("/")
    return bucket, key


def read_csv_s3(uri):
    b, k = s3_parts(uri)
    body = boto3.client("s3").get_object(Bucket=b, Key=k)["Body"].read()
    return pd.read_csv(io.BytesIO(body))


def read_xlsx_s3(uri, **kw):
    b, k = s3_parts(uri)
    body = boto3.client("s3").get_object(Bucket=b, Key=k)["Body"].read()
    return pd.read_excel(io.BytesIO(body), **kw)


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


def color_health(v):
    c = {"RED": "#FF4B4B", "AMBER": "#FFA500", "GREEN": "#21C55D"}.get(str(v).upper(), "")
    return f"background-color:{c};color:white;font-weight:bold" if c else ""


def color_severity(v):
    return {
        "HIGH":   "background-color:#FF4B4B;color:white;font-weight:bold",
        "MEDIUM": "background-color:#FFA500;color:white;font-weight:bold",
    }.get(str(v).upper(), "")


def color_pending_status(v):
    return {
        "NOT_RUN": "background-color:#FF4B4B;color:white;font-weight:bold",
        "PARTIAL": "background-color:#FFA500;color:white;font-weight:bold",
        "COMPLETE": "background-color:#21C55D;color:white;font-weight:bold",
    }.get(str(v).upper(), "")


def style_col(df, col, fn):
    s = df.style
    if col in df.columns:
        try:
            s = s.map(fn, subset=[col])
        except AttributeError:
            s = s.applymap(fn, subset=[col])
    return s


def norm_cols(df):
    df.columns = [c.strip().lower().replace(" ", "_") for c in df.columns]
    remap = {}
    for c in df.columns:
        if c in ("minidc_category", "miniDC_category"):
            remap[c] = "category"
        elif c in ("l2_category", "L2_category"):
            remap[c] = "sub_category"
    return df.rename(columns=remap)


def to_zip(dfs: dict) -> bytes:
    import zipfile
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, df in dfs.items():
            b = io.StringIO()
            (df if df is not None else pd.DataFrame()).to_csv(b, index=False)
            zf.writestr(f"{name}.csv", b.getvalue())
    return buf.getvalue()


def to_excel(dfs: dict) -> tuple:
    """Returns (bytes_or_none, error_msg_or_none)."""
    try:
        import openpyxl  # noqa: F401
    except ImportError:
        return None, "openpyxl not installed — run `pip install openpyxl` and restart."
    try:
        buf = io.BytesIO()
        with pd.ExcelWriter(buf, engine="openpyxl") as w:
            for name, df in dfs.items():
                (df if df is not None else pd.DataFrame()).to_excel(
                    w, sheet_name=name[:31], index=False
                )
        return buf.getvalue(), None
    except Exception as e:
        return None, str(e)


# ── loader (no st.* calls inside) ────────────────────────────────────────────
@st.cache_data(show_spinner="Loading data from S3…")
def load_all(reports_path: str):
    warns = []
    REQUIRED = {"summary", "file_registry"}

    def safe_csv(name):
        """
        Scan the S3 prefix for any file matching name*.csv (case-insensitive).
        Falls back to name.csv / Title.csv if listing fails.
        Returns (DataFrame, found_uri).
        """
        base = reports_path.rstrip("/")
        candidates = [f"{name}.csv", f"{name.title()}.csv"]
        try:
            s3c = boto3.client("s3")
            bucket, prefix_key = base.replace("s3://", "").split("/", 1)
            prefix_key = prefix_key.rstrip("/") + "/"
            pages = s3c.get_paginator("list_objects_v2").paginate(
                Bucket=bucket, Prefix=prefix_key
            )
            for page in pages:
                for obj in page.get("Contents", []):
                    fname = obj["Key"].split("/")[-1]
                    if fname.lower().startswith(name.lower()) and fname.lower().endswith(".csv"):
                        if fname not in candidates:
                            candidates.append(fname)
        except Exception as exc:
            _log.warning("S3 listing failed for prefix %s: %s", base, exc)

        for filename in candidates:
            uri = f"{base}/{filename}"
            try:
                df = read_csv_s3(uri)
                df.columns = [c.strip() for c in df.columns]
                return df, uri
            except Exception as exc:
                _log.debug("Could not read %s: %s", uri, exc)
        return pd.DataFrame(), None

    def load(name):
        df, found_uri = safe_csv(name)
        if df.empty and found_uri is None:
            if name in REQUIRED:
                warns.append(f"❌ Required report not found: **{name}** — checked {reports_path}/")
            else:
                warns.append(f"ℹ️ Optional report not generated: **{name}** (e.g. no anomalies detected)")
        return df

    summary = load("summary")
    filereg = load("file_registry")
    ym      = load("yearmonth_stats")
    col     = load("col_stats")
    anom    = load("anomalies")
    pending = load("pending")

    # manifest
    try:
        manifest = norm_cols(read_csv_s3(MANIFEST_S3))
    except Exception as e:
        warns.append(f"ℹ️ Manifest not loaded — {e}")
        manifest = pd.DataFrame()

    # minidc xlsx
    try:
        minidc = norm_cols(read_xlsx_s3(MINIDC_S3))
    except Exception as e:
        warns.append(f"ℹ️ MiniDC xlsx not loaded — {e}")
        minidc = pd.DataFrame()

    # overview: prefer minidc, fall back to manifest
    desc_src = minidc if "dataset_description" in minidc.columns else manifest
    overview = (
        desc_src[["category", "dataset_description"]].drop_duplicates()
        if "category" in desc_src.columns and "dataset_description" in desc_src.columns
        else pd.DataFrame()
    )

    # enrich summary with manifest columns (avoid duplicates)
    if not summary.empty and not manifest.empty and "ref_code" in manifest.columns:
        ref_cols = [c for c in ["ref_code", "category", "sub_category", "filename", "table_name"]
                    if c in manifest.columns]
        merge_cols = [c for c in ref_cols if c == "ref_code" or c not in summary.columns]
        if len(merge_cols) > 1:
            summary = summary.merge(
                manifest[merge_cols].drop_duplicates("ref_code"), on="ref_code", how="left"
            )

    if not summary.empty and not overview.empty and "category" in summary.columns:
        if "dataset_description" not in summary.columns:
            summary = summary.merge(overview, on="category", how="left")

    # enrich filereg with manifest columns (avoid duplicates)
    if not filereg.empty and not manifest.empty and "ref_code" in manifest.columns:
        fr_cols = [c for c in ["ref_code", "filename", "table_name", "category", "sub_category"]
                   if c in manifest.columns]
        merge_cols = [c for c in fr_cols if c == "ref_code" or c not in filereg.columns]
        if len(merge_cols) > 1:
            filereg = filereg.merge(
                manifest[merge_cols].drop_duplicates("ref_code"), on="ref_code", how="left"
            )

    return summary, filereg, ym, col, anom, pending, overview, manifest, warns


# ══════════════════════════════════════════════════════════════════════════════
# SIDEBAR
# ══════════════════════════════════════════════════════════════════════════════
st.sidebar.title("🏥 Trust Catalog Profiler")
st.sidebar.markdown("---")

# ── auto-load on startup ──────────────────────────────────────────────────────
if "data" not in st.session_state:
    try:
        st.session_state["data"] = load_all(REPORTS_PATH.rstrip("/"))
    except Exception as e:
        st.sidebar.error(f"Load failed: {e}")
        st.session_state["data"] = None

if st.session_state["data"] is None:
    st.title("🏥 Trust Catalog Profiler")
    st.error("Failed to load data. Check `REPORTS_PATH` in the backend config and your AWS credentials.")
    st.stop()

summary, filereg, ym, col, anom, pending, overview, manifest, warns = st.session_state["data"]

# ── load notices (main area, above tabs) ─────────────────────────────────────
if warns:
    errors = [w for w in warns if w.startswith("❌")]
    infos  = [w for w in warns if w.startswith("ℹ️")]
    with st.expander("⚠️ Load notices — click to expand", expanded=bool(errors)):
        for w in errors:
            st.warning(w)
        for w in infos:
            st.info(w)

# ── debug expander ────────────────────────────────────────────────────────────
with st.sidebar.expander("🔍 Debug info"):
    for label, df in [("Summary", summary), ("File Reg", filereg),
                      ("Yearmonth", ym), ("Col Stats", col),
                      ("Anomalies", anom), ("Pending", pending), ("Manifest", manifest)]:
        st.write(f"{label}: {len(df)} rows")
    if not col.empty:
        st.write("Col cols:", list(col.columns))
    if not ym.empty:
        st.write("YM cols:", list(ym.columns))

st.sidebar.markdown("---")

# ── filter header + clear button ──────────────────────────────────────────────
_FILTER_KEYS = ["f_cat", "f_l2", "f_ref", "f_fn", "f_shi", "f_health"]
col_hdr, col_btn = st.sidebar.columns([2, 1])
col_hdr.subheader("🔍 Filters")
if col_btn.button("✖ Clear", key="clear_filters"):
    for k in _FILTER_KEYS:
        st.session_state[k] = []   # set to empty — works even if key not yet in state
    st.rerun()

st.sidebar.caption("No selection = show all data")

# ── build a combined lookup df for cascading: summary enriched with manifest ──
# If summary is missing category / sub_category (manifest merge failed),
# fall back to reading them directly from manifest.
def _cascade_base():
    df = summary.copy() if not summary.empty else pd.DataFrame()
    needed = {"category", "sub_category", "ref_code", "shi_category"}
    missing = needed - set(df.columns)
    if missing and not manifest.empty:
        fill_cols = [c for c in ["ref_code"] + list(missing) if c in manifest.columns]
        if "ref_code" in fill_cols and len(fill_cols) > 1:
            m = manifest[fill_cols].drop_duplicates("ref_code")
            if df.empty:
                df = m
            elif "ref_code" in df.columns:
                for mc in [c for c in fill_cols if c != "ref_code"]:
                    if mc not in df.columns:
                        df = df.merge(m[["ref_code", mc]], on="ref_code", how="left")
    return df

_cascade_df = _cascade_base()

# ── cascading filters — each filter narrows the options of every filter below ─
# Layer 1: Category
all_cats = sorted(_cascade_df["category"].dropna().unique().tolist()) \
           if "category" in _cascade_df.columns else []
sel_cat  = st.sidebar.multiselect("Category", all_cats, default=[], key="f_cat")
_sf1 = _cascade_df[_cascade_df["category"].isin(sel_cat)] if sel_cat else _cascade_df

# Layer 2: Sub Category (narrows based on Category)
all_l2 = sorted(_sf1["sub_category"].dropna().unique().tolist()) \
         if "sub_category" in _sf1.columns else []
sel_l2 = st.sidebar.multiselect("Sub Category", all_l2, default=[], key="f_l2")
_sf2 = _sf1[_sf1["sub_category"].isin(sel_l2)] if sel_l2 else _sf1

# Layer 3: ref_code (narrows based on Category + Sub Category)
all_ref = sorted(_sf2["ref_code"].dropna().unique().tolist()) \
          if "ref_code" in _sf2.columns else []
sel_ref = st.sidebar.multiselect("ref_code", all_ref, default=[], key="f_ref")
_sf3 = _sf2[_sf2["ref_code"].isin(sel_ref)] if sel_ref else _sf2

# Layer 4: Table / Filename (narrows based on above)
all_fn = sorted(_sf3["filename"].dropna().unique().tolist()) \
         if "filename" in _sf3.columns else (
             sorted(_sf3["table_name"].dropna().unique().tolist())
             if "table_name" in _sf3.columns else []
         )
sel_fn = st.sidebar.multiselect("Table / Filename", all_fn, default=[], key="f_fn")
_sf4   = _sf3[_sf3["filename"].isin(sel_fn)] if (sel_fn and "filename" in _sf3.columns) else (
         _sf3[_sf3["table_name"].isin(sel_fn)] if (sel_fn and "table_name" in _sf3.columns) else _sf3)

# Layer 5: SHI Category (narrows based on above)
all_shi = sorted(_sf4["shi_category"].dropna().unique().tolist()) \
          if "shi_category" in _sf4.columns else []
sel_shi = st.sidebar.multiselect("SHI Category", all_shi, default=[], key="f_shi")
_sf5    = _sf4[_sf4["shi_category"].isin(sel_shi)] if sel_shi else _sf4

# Layer 6: Data Health (narrows based on above)
all_health_avail = sorted(_sf5["data_health"].dropna().unique().tolist()) \
                   if "data_health" in _sf5.columns else ["RED", "AMBER", "GREEN"]
sel_health = st.sidebar.multiselect("Data Health", ["RED", "AMBER", "GREEN"],
                                    default=[], key="f_health")

# ── apply all filters ─────────────────────────────────────────────────────────
def filt(df):
    f = df.copy()
    if sel_cat    and "category"     in f.columns: f = f[f["category"].isin(sel_cat)]
    if sel_l2     and "sub_category" in f.columns: f = f[f["sub_category"].isin(sel_l2)]
    if sel_ref    and "ref_code"        in f.columns: f = f[f["ref_code"].isin(sel_ref)]
    if sel_fn:
        if "filename" in f.columns:
            f = f[f["filename"].isin(sel_fn)]
        elif "table_name" in f.columns:
            f = f[f["table_name"].isin(sel_fn)]
    if sel_shi    and "shi_category" in f.columns: f = f[f["shi_category"].isin(sel_shi)]
    if sel_health and "data_health"  in f.columns: f = f[f["data_health"].isin(sel_health)]
    return f

fs     = filt(summary)
active = set(fs["ref_code"].dropna().unique()) if "ref_code" in fs.columns else set()

def filt_ref(df):
    if active and "ref_code" in df.columns:
        return df[df["ref_code"].isin(active)].copy()
    return df.copy()

ffr  = filt_ref(filereg)
fym  = filt_ref(ym)
fcol = filt_ref(col)
fan  = filt_ref(anom)
fpnd = filt_ref(pending) if not pending.empty else pending.copy()


# ══════════════════════════════════════════════════════════════════════════════
# TABS
# ══════════════════════════════════════════════════════════════════════════════
t_sum, t_fr, t_ym, t_col, t_an, t_pnd = st.tabs([
    "📋 Summary", "📁 File Registry", "📅 Yearmonth Stats",
    "🔢 Column Stats", "🚨 Anomalies", "⏳ Pending",
])


# ══════════════════════════════════════════════════════════════════════════════
# TAB 1 — SUMMARY
# ══════════════════════════════════════════════════════════════════════════════
with t_sum:
    st.header("Overall Summary")

    total_tables = len(fs)
    total_files  = int(fs["total_files"].sum())    if "total_files"  in fs.columns else ffr.shape[0]
    total_rows   = int(fs["total_rows"].sum())     if "total_rows"   in fs.columns else 0
    total_size   = round(float(fs["size_MB"].sum()), 2) if "size_MB" in fs.columns else 0.0
    total_cols   = int(fs["col_count"].sum())      if "col_count"    in fs.columns else 0
    total_anom   = int(fs["anomaly_total"].sum())  if "anomaly_total" in fs.columns else 0
    n_red        = int((fs["data_health"] == "RED").sum())   if "data_health" in fs.columns else 0
    n_amber      = int((fs["data_health"] == "AMBER").sum()) if "data_health" in fs.columns else 0
    n_green      = int((fs["data_health"] == "GREEN").sum()) if "data_health" in fs.columns else 0

    c1, c2, c3, c4, c5, c6, c7, c8, c9 = st.columns(9)
    c1.metric("Datasets",      fmt_num(total_tables))
    c2.metric("Total Files",   fmt_num(total_files))
    c3.metric("Total Rows",    fmt_rows(total_rows))
    c4.metric("Total Columns", fmt_num(total_cols))
    c5.metric("Total Size",    f"{total_size:,.1f} MB")
    c6.metric("Anomalies",     fmt_num(total_anom))
    c7.metric("🔴 RED",        n_red)
    c8.metric("🟠 AMBER",      n_amber)
    c9.metric("🟢 GREEN",      n_green)

    st.markdown("---")
    st.subheader("Health Distribution")
    if "data_health" in fs.columns and not fs.empty:
        hc = fs["data_health"].value_counts().reindex(["RED", "AMBER", "GREEN"], fill_value=0)
        st.bar_chart(hc)

    st.markdown("---")
    st.subheader("Dataset Table")
    disp_cols = [
        "table_name", "category", "sub_category", "ref_code", "shi_category", "filename",
        "dataset_description", "total_files", "total_rows", "size_MB", "col_count",
        "date_col", "date_format", "date_min", "date_max",
        "high_null_cols", "medium_null_cols",
        "anomaly_total", "anomaly_high", "anomaly_medium",
        "top_anomaly_checks", "data_health",
    ]
    show = [c for c in disp_cols if c in fs.columns]
    if show:
        st.dataframe(style_col(fs[show].reset_index(drop=True), "data_health", color_health),
                     use_container_width=True, height=450)
    else:
        st.info("No summary data for current filters.")

    st.markdown("---")
    st.subheader("Dataset Detail")
    refs = sorted(fs["ref_code"].dropna().unique()) if "ref_code" in fs.columns else []
    if refs:
        sel_drill = st.selectbox("Select ref_code", refs, key="drill")
        drill_rows = fs[fs["ref_code"] == sel_drill]
        if not drill_rows.empty:
            row = drill_rows.iloc[0]
            d1, d2, d3 = st.columns(3)
            with d1:
                for lbl, k in [("Table Name", "table_name"), ("ref_code", "ref_code"),
                                ("SHI Category", "shi_category"),
                                ("Category", "category"), ("Sub Category", "sub_category"),
                                ("Filename", "filename"), ("Description", "dataset_description")]:
                    st.markdown(f"**{lbl}:** {row.get(k, '—')}")
            with d2:
                for lbl, k in [("Total Files", "total_files"), ("Total Rows", "total_rows"),
                                ("Columns", "col_count"), ("High Null Cols", "high_null_cols"),
                                ("Medium Null Cols", "medium_null_cols"),
                                ("Date Column", "date_col"), ("Date Format", "date_format"),
                                ("Date Min", "date_min"), ("Date Max", "date_max")]:
                    val = row.get(k)
                    display = fmt_num(val) if k in ("total_files","total_rows","col_count",
                                                     "high_null_cols","medium_null_cols") else (val or "—")
                    st.markdown(f"**{lbl}:** {display}")
            with d3:
                hv  = str(row.get("data_health", "—")).upper()
                clr = {"RED": "#FF4B4B", "AMBER": "#FFA500", "GREEN": "#21C55D"}.get(hv, "#888")
                st.markdown(
                    f'**Data Health:** <span style="background:{clr};color:white;'
                    f'padding:3px 12px;border-radius:4px;font-weight:bold">{hv}</span>',
                    unsafe_allow_html=True,
                )
                st.markdown(
                    f"**Anomalies (H / M / Total):** "
                    f"{fmt_num(row.get('anomaly_high'))} / "
                    f"{fmt_num(row.get('anomaly_medium'))} / "
                    f"{fmt_num(row.get('anomaly_total'))}"
                )
                st.markdown(f"**Top Checks:** {row.get('top_anomaly_checks', '—')}")
    else:
        st.info("No datasets match current filters.")

    st.markdown("---")
    st.subheader("⬇️ Download")
    dl = {"Summary": fs, "File Registry": ffr, "Yearmonth Stats": fym,
          "Column Stats": fcol, "Anomalies": fan}
    z1, z2 = st.columns(2)
    with z1:
        st.download_button("📥 ZIP (CSVs)", to_zip(dl),
                           "trust_catalog.zip", "application/zip")
    with z2:
        xl, xl_err = to_excel(dl)
        if xl_err:
            st.warning(f"Excel unavailable: {xl_err}")
        else:
            st.download_button("📥 Excel (.xlsx)", xl,
                               "trust_catalog.xlsx",
                               "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")


# ══════════════════════════════════════════════════════════════════════════════
# TAB 2 — FILE REGISTRY
# ══════════════════════════════════════════════════════════════════════════════
with t_fr:
    st.header("File Registry")
    if ffr.empty:
        st.info("No file registry data for current filters.")
    else:
        n_ds = ffr["ref_code"].nunique() if "ref_code" in ffr.columns else "—"
        st.markdown(f"**{len(ffr)} files** across **{n_ds} datasets**")

        size_col = "size_MB" if "size_MB" in ffr.columns else None
        if size_col and "ref_code" in ffr.columns:
            sz = ffr.groupby("ref_code")[size_col].sum().sort_values(ascending=False).head(30)
            st.subheader("Top 30 Datasets by Size")
            st.bar_chart(sz)

        st.markdown("---")
        st.dataframe(ffr.reset_index(drop=True), use_container_width=True, height=500)

    st.download_button("📥 Download (ZIP)", to_zip({"File Registry": ffr}),
                       "file_registry.zip", "application/zip")


# ══════════════════════════════════════════════════════════════════════════════
# TAB 3 — YEARMONTH STATS
# ══════════════════════════════════════════════════════════════════════════════
with t_ym:
    st.header("Yearmonth Stats — Year-on-Year Trend")
    if fym.empty:
        st.info("No yearmonth stats for current filters.")
    else:
        row_col = ("total_rows" if "total_rows" in fym.columns
                   else "row_count" if "row_count" in fym.columns else None)

        ym_refs = sorted(fym["ref_code"].dropna().unique()) if "ref_code" in fym.columns else []
        if ym_refs:
            sel_ymr = st.selectbox("Select dataset (ref_code)", ym_refs, key="ymsel")
            yms = fym[fym["ref_code"] == sel_ymr].copy()

            # show date format used for this dataset
            if "date_col" in yms.columns or "date_format" in yms.columns:
                dc  = yms["date_col"].iloc[0]    if "date_col"    in yms.columns and not yms.empty else "—"
                dfmt = yms["date_format"].iloc[0] if "date_format" in yms.columns and not yms.empty else "—"
                dm_min = yms["date_min"].iloc[0]  if "date_min"    in yms.columns and not yms.empty else "—"
                dm_max = yms["date_max"].iloc[0]  if "date_max"    in yms.columns and not yms.empty else "—"
                m1, m2, m3, m4 = st.columns(4)
                m1.info(f"**Date Column:** {dc or '—'}")
                m2.info(f"**Date Format:** {dfmt or '—'}")
                m3.info(f"**Earliest Date:** {dm_min or '—'}")
                m4.info(f"**Latest Date:** {dm_max or '—'}")

            if "yearmonth" in yms.columns:
                yms["yearmonth"] = yms["yearmonth"].astype(str).str.strip()

                dated = yms[yms["yearmonth"].str.match(r"^\d{6}$")].copy()
                dated = dated.sort_values("yearmonth")

                # ── Year-level trend: 2 lines — SHI vs Non-SHI ──────────────
                if not dated.empty and row_col and "shi_category" in dated.columns:
                    dated["year"] = dated["yearmonth"].str[:4].astype(int)
                    # normalise shi label: anything truthy and not blank/None = "SHI"
                    dated["_shi_label"] = dated["shi_category"].fillna("").astype(str).str.strip()
                    dated["_shi_label"] = dated["_shi_label"].apply(
                        lambda v: "SHI" if v and v.lower() not in ("", "nan", "none", "non-shi", "nonshi") else "Non-SHI"
                    )
                    year_pivot = (
                        dated.groupby(["year", "_shi_label"])[row_col]
                        .sum()
                        .unstack("_shi_label")
                        .sort_index()
                    )
                    # ensure both columns exist even if one SHI type is absent
                    for lbl in ("SHI", "Non-SHI"):
                        if lbl not in year_pivot.columns:
                            year_pivot[lbl] = 0
                    year_pivot = year_pivot[["SHI", "Non-SHI"]]
                    year_pivot.index = year_pivot.index.astype(str)

                    st.subheader(f"Yearly Row Count — SHI vs Non-SHI ({sel_ymr})")
                    st.line_chart(year_pivot)

                # ── full bar chart incl UNKNOWN ──────────────────────────────
                yms["ym_label"] = (yms["yearmonth"]
                                   .replace({"nan": "UNKNOWN", "": "UNKNOWN"})
                                   .fillna("UNKNOWN"))
                yms_sorted = yms.sort_values(
                    "ym_label",
                    key=lambda s: s.map(lambda v: ("1" + v) if v[:4].isdigit() else ("2" + v))
                )
                if row_col:
                    st.subheader(f"Row Count — Full Timeline incl. UNKNOWN ({sel_ymr})")
                    st.bar_chart(yms_sorted.set_index("ym_label")[[row_col]])

                if not dated.empty and "null_date_count" in dated.columns and row_col:
                    dated["null_date_pct"] = (
                        dated["null_date_count"] / dated[row_col].replace(0, pd.NA) * 100
                    ).round(2)
                    st.subheader("Null Date % — Timeline (dated months only)")
                    st.line_chart(dated.set_index("yearmonth")[["null_date_pct"]])

                unk = yms[~yms["yearmonth"].str.match(r"^\d{6}$")]
                if not unk.empty and row_col:
                    st.info(
                        f"**{fmt_num(unk[row_col].sum())} rows** in "
                        f"{len(unk)} UNKNOWN/null partition(s) — included in bar chart above."
                    )

        st.markdown("---")
        # show all columns except internal metadata ones
        ym_display_cols = [c for c in fym.columns if c not in ("date_min", "date_max")]
        st.dataframe(fym[ym_display_cols].reset_index(drop=True), use_container_width=True, height=400)

    st.download_button("📥 Download (ZIP)", to_zip({"Yearmonth Stats": fym}),
                       "yearmonth_stats.zip", "application/zip")


# ══════════════════════════════════════════════════════════════════════════════
# TAB 4 — COLUMN STATS
# ══════════════════════════════════════════════════════════════════════════════
with t_col:
    st.header("Column Stats")
    if fcol.empty:
        st.info("No column stats for current filters.")
    else:
        name_col = ("col_name" if "col_name" in fcol.columns
                    else "column_name" if "column_name" in fcol.columns else None)

        cs_refs = sorted(fcol["ref_code"].dropna().unique()) if "ref_code" in fcol.columns else []
        if cs_refs:
            sel_csr = st.selectbox("Select dataset (ref_code)", cs_refs, key="cssel")
            cs = fcol[fcol["ref_code"] == sel_csr].copy()

            # show table_name if available
            if "table_name" in cs.columns and not cs.empty:
                st.caption(f"Table: **{cs['table_name'].iloc[0]}**")

            if name_col and "null_pct" in cs.columns:
                st.subheader(f"Null % per Column — {sel_csr}")
                st.bar_chart(cs.set_index(name_col)[["null_pct"]].sort_values("null_pct", ascending=False))

            if name_col and "distinct_count" in cs.columns:
                st.subheader(f"Distinct Count per Column — {sel_csr}")
                st.bar_chart(cs.set_index(name_col)[["distinct_count"]].sort_values("distinct_count", ascending=False))

        st.markdown("---")
        st.dataframe(fcol.reset_index(drop=True), use_container_width=True, height=400)

    st.download_button("📥 Download (ZIP)", to_zip({"Column Stats": fcol}),
                       "col_stats.zip", "application/zip")


# ══════════════════════════════════════════════════════════════════════════════
# TAB 5 — ANOMALIES
# ══════════════════════════════════════════════════════════════════════════════
with t_an:
    st.header("Anomaly Details")
    if fan.empty:
        st.info("No anomalies for current filters.")
    else:
        ac1, ac2 = st.columns(2)
        sev_sel    = ac1.multiselect("Severity", ["HIGH", "MEDIUM"],
                                     default=["HIGH", "MEDIUM"], key="asev")
        check_opts = sorted(fan["check_name"].dropna().unique()) if "check_name" in fan.columns else []
        chk_sel    = ac2.multiselect("Check Name", check_opts, default=check_opts, key="achk")

        av = fan.copy()
        if sev_sel    and "severity"   in av.columns: av = av[av["severity"].isin(sev_sel)]
        if chk_sel    and "check_name" in av.columns: av = av[av["check_name"].isin(chk_sel)]

        if "severity" in av.columns:
            av = (av.assign(_o=av["severity"].map({"HIGH": 0, "MEDIUM": 1}).fillna(2))
                    .sort_values("_o").drop(columns="_o"))

        st.markdown(f"**{len(av)} anomalies** shown")

        if "check_name" in av.columns and "severity" in av.columns and not av.empty:
            st.subheader("Anomaly Count by Check × Severity")
            st.bar_chart(av.groupby(["check_name", "severity"]).size().unstack(fill_value=0))

        st.markdown("---")
        acols = [c for c in ["table_name", "ref_code", "shi_category", "check_name", "severity",
                              "scope", "dimension", "detail"] if c in av.columns]
        if acols:
            st.dataframe(style_col(av[acols].reset_index(drop=True), "severity", color_severity),
                         use_container_width=True, height=500)

    st.download_button("📥 Download (ZIP)", to_zip({"Anomalies": fan}),
                       "anomalies.zip", "application/zip")


# ══════════════════════════════════════════════════════════════════════════════
# TAB 6 — PENDING REPORT
# ══════════════════════════════════════════════════════════════════════════════
with t_pnd:
    st.header("⏳ Pending — Report Completeness")
    st.markdown(
        "Shows which datasets are missing reports. "
        "Use the **action** column to know what to re-run."
    )

    if fpnd.empty:
        st.info("No pending report available — run Phase 2 of the notebook to generate it.")
    else:
        # summary counts
        complete_ct = int((fpnd["status"] == "COMPLETE").sum()) if "status" in fpnd.columns else 0
        partial_ct  = int((fpnd["status"] == "PARTIAL").sum())  if "status" in fpnd.columns else 0
        notrun_ct   = int((fpnd["status"] == "NOT_RUN").sum())  if "status" in fpnd.columns else 0

        pc1, pc2, pc3 = st.columns(3)
        pc1.metric("🟢 Complete",  complete_ct)
        pc2.metric("🟠 Partial",   partial_ct)
        pc3.metric("🔴 Not Run",   notrun_ct)

        st.markdown("---")

        # filter to show only incomplete if any exist
        show_pending_only = st.checkbox("Show only incomplete datasets", value=True)
        if show_pending_only and "status" in fpnd.columns:
            pnd_display = fpnd[fpnd["status"] != "COMPLETE"].copy()
        else:
            pnd_display = fpnd.copy()

        if pnd_display.empty:
            st.success("All datasets are complete! Nothing to re-run.")
        else:
            pnd_cols = [c for c in ["table_name", "ref_code", "shi_category",
                                    "has_file_registry", "has_yearmonth_stats",
                                    "has_col_stats", "anomaly_count",
                                    "status", "missing_reports", "action"]
                        if c in pnd_display.columns]
            if pnd_cols:
                st.dataframe(
                    style_col(pnd_display[pnd_cols].reset_index(drop=True),
                              "status", color_pending_status),
                    use_container_width=True, height=450
                )

            st.markdown("---")
            st.subheader("How to re-run a missing dataset")
            st.code(
                "# 1. Open trust_catalog_profiler.ipynb in your Spark environment\n"
                "# 2. In Cell 9 (Stale Checkpoint Cleanup), run it to auto-delete stale checkpoints\n"
                "#    OR manually delete a checkpoint in S3:\n"
                "#       s3://<bucket>/trust_catalog/runs/<DAY>/artifacts/_checkpoint/<ref_code>|<shi_category>\n"
                "# 3. Re-run Cell 10 (Phase 1) — it will process only un-checkpointed datasets\n"
                "# 4. Re-run Cell 11 (Phase 2) to regenerate aggregated reports\n"
                "# 5. Re-run Cell 12 (Phase 3) to export updated CSVs",
                language="bash"
            )

    st.download_button("📥 Download Pending (ZIP)", to_zip({"Pending": fpnd}),
                       "pending.zip", "application/zip")
