"""
Trust Catalog Profiler — Streamlit Dashboard
Run:  streamlit run streamlit_app.py --server.port 8501 --server.address 0.0.0.0
"""

import io
from typing import Optional
import boto3
import pandas as pd
import streamlit as st

# ══════════════════════════════════════════════════════════════════════════════
# CONFIGURATION — update these three paths before running
# ══════════════════════════════════════════════════════════════════════════════
MANIFEST_S3  = "s3://your-bucket/config/master_dataset_manifest.csv"
MINIDC_S3    = "s3://your-bucket/config/miniDC_v1_0.xlsx"
REPORTS_PATH = "s3://your-bucket/trust_catalog/runs/20260406/reports"
# ══════════════════════════════════════════════════════════════════════════════

st.set_page_config(
    page_title="Trust Catalog Profiler",
    page_icon="🏥",
    layout="wide",
    initial_sidebar_state="expanded",
)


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


def color_health(v):
    c = {"RED": "#FF4B4B", "AMBER": "#FFA500", "GREEN": "#21C55D"}.get(str(v).upper(), "")
    return f"background-color:{c};color:white;font-weight:bold" if c else ""


def color_severity(v):
    return {
        "HIGH":   "background-color:#FF4B4B;color:white;font-weight:bold",
        "MEDIUM": "background-color:#FFA500;color:white;font-weight:bold",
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
    """Normalise column names: lowercase + strip; remap miniDC/L2 casing."""
    df.columns = [c.strip().lower().replace(" ", "_") for c in df.columns]
    remap = {}
    for c in df.columns:
        if c == "minidc_category":
            remap[c] = "miniDC_category"
        elif c == "l2_category":
            remap[c] = "L2_category"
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


def to_excel(dfs: dict) -> Optional[bytes]:
    try:
        import openpyxl  # noqa: F401
    except ImportError:
        st.warning("openpyxl not installed — run `pip install openpyxl` and restart.")
        return None
    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine="openpyxl") as w:
        for name, df in dfs.items():
            (df if df is not None else pd.DataFrame()).to_excel(
                w, sheet_name=name[:31], index=False
            )
    return buf.getvalue()


# ── loader (no st.* calls inside) ────────────────────────────────────────────
@st.cache_data(show_spinner="Loading data from S3…")
def load_all(reports_path: str):
    warns = []

    REQUIRED = {"summary", "file_registry"}

    def safe_csv(name):
        """
        Try name.csv and Title.csv first, then scan the S3 prefix for any
        file starting with that name (handles name_YYYYMMDD.csv variants).
        Returns (DataFrame, found_uri) — DataFrame is empty if nothing found.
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
        except Exception:
            pass

        for filename in candidates:
            uri = f"{base}/{filename}"
            try:
                df = read_csv_s3(uri)
                df.columns = [c.strip() for c in df.columns]
                return df, uri
            except Exception:
                pass
        return pd.DataFrame(), None

    def load(name):
        df, found_uri = safe_csv(name)
        if df.empty and found_uri is None:
            if name in REQUIRED:
                warns.append(f"❌ Required report not found: **{name}** — checked {reports_path}/")
            else:
                warns.append(f"ℹ️ Optional report not generated: **{name}** (no data or not yet run)")
        return df

    summary  = load("summary")
    filereg  = load("file_registry")
    ym       = load("yearmonth_stats")
    col      = load("col_stats")
    anom     = load("anomalies")

    # manifest
    try:
        manifest = norm_cols(read_csv_s3(MANIFEST_S3))
    except Exception as e:
        warns.append(f"manifest — {e}")
        manifest = pd.DataFrame()

    # minidc xlsx
    try:
        minidc = norm_cols(read_xlsx_s3(MINIDC_S3))
    except Exception as e:
        warns.append(f"minidc xlsx — {e}")
        minidc = pd.DataFrame()

    # overview: prefer minidc, fall back to manifest
    desc_src = (minidc if "dataset_description" in minidc.columns else manifest)
    overview = (
        desc_src[["miniDC_category", "dataset_description"]].drop_duplicates()
        if "miniDC_category" in desc_src.columns and "dataset_description" in desc_src.columns
        else pd.DataFrame()
    )

    # enrich summary
    if not summary.empty and not manifest.empty and "ref_code" in manifest.columns:
        ref_cols = [c for c in ["ref_code", "miniDC_category", "L2_category", "filename"]
                    if c in manifest.columns]
        summary = summary.merge(
            manifest[ref_cols].drop_duplicates("ref_code"), on="ref_code", how="left"
        )
    if not summary.empty and not overview.empty and "miniDC_category" in summary.columns:
        summary = summary.merge(overview, on="miniDC_category", how="left")

    # enrich filereg
    if not filereg.empty and not manifest.empty and "ref_code" in manifest.columns:
        fr_cols = [c for c in ["ref_code", "filename", "miniDC_category", "L2_category"]
                   if c in manifest.columns]
        filereg = filereg.merge(
            manifest[fr_cols].drop_duplicates("ref_code"), on="ref_code", how="left"
        )

    return summary, filereg, ym, col, anom, overview, manifest, warns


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
    st.error("Failed to load data. Check the `REPORTS_PATH` in the backend config and your AWS credentials.")
    st.stop()

summary, filereg, ym, col, anom, overview, manifest, warns = st.session_state["data"]

if warns:
    errors   = [w for w in warns if w.startswith("❌")]
    infos    = [w for w in warns if w.startswith("ℹ️")]
    expanded = bool(errors)
    with st.expander("⚠️ Load notices — click to expand", expanded=expanded):
        for w in errors: st.warning(w, icon="❌")
        for w in infos:  st.info(w,    icon="ℹ️")

# ── debug expander ────────────────────────────────────────────────────────────
with st.sidebar.expander("🔍 Debug"):
    for label, df in [("Summary", summary), ("File Reg", filereg),
                      ("Yearmonth", ym), ("Col Stats", col),
                      ("Anomalies", anom), ("Manifest", manifest)]:
        st.write(f"{label}: {len(df)} rows")
    if not col.empty:
        st.write("Col cols:", list(col.columns))
    if not ym.empty:
        st.write("YM cols:", list(ym.columns))

st.sidebar.markdown("---")
col_hdr, col_btn = st.sidebar.columns([2, 1])
col_hdr.subheader("🔍 Filters")
if col_btn.button("✖ Clear", use_container_width=True, key="clear_filters"):
    for k in ["f_cat", "f_l2", "f_ref", "f_fn", "f_shi", "f_health"]:
        if k in st.session_state:
            del st.session_state[k]
    st.rerun()

# ── cascading filters — each narrows the next ─────────────────────────────────
# miniDC Category
all_cats = sorted(summary["miniDC_category"].dropna().unique().tolist()) \
           if "miniDC_category" in summary.columns else []
sel_cat  = st.sidebar.multiselect("miniDC Category", all_cats, default=all_cats, key="f_cat")
_s1 = summary[summary["miniDC_category"].isin(sel_cat)] \
      if sel_cat and "miniDC_category" in summary.columns else summary

# L2 Category (scoped to miniDC selection)
all_l2  = sorted(_s1["L2_category"].dropna().unique().tolist()) \
          if "L2_category" in _s1.columns else []
sel_l2  = st.sidebar.multiselect("L2 Sub-category", all_l2, default=all_l2, key="f_l2")
_s2 = _s1[_s1["L2_category"].isin(sel_l2)] \
      if sel_l2 and "L2_category" in _s1.columns else _s1

# ref_code (scoped to L2 selection)
all_ref = sorted(_s2["ref_code"].dropna().unique().tolist()) \
          if "ref_code" in _s2.columns else []
sel_ref = st.sidebar.multiselect("ref_code", all_ref, default=all_ref, key="f_ref")
_s3 = _s2[_s2["ref_code"].isin(sel_ref)] \
      if sel_ref and "ref_code" in _s2.columns else _s2

# Filename (scoped to ref_code selection)
all_fn  = sorted(_s3["filename"].dropna().unique().tolist()) \
          if "filename" in _s3.columns else []
sel_fn  = st.sidebar.multiselect("Table / Filename", all_fn, default=all_fn, key="f_fn")

# SHI Category & Data Health (independent)
all_shi = sorted(summary["shi_category"].dropna().unique().tolist()) \
          if "shi_category" in summary.columns else []
sel_shi = st.sidebar.multiselect("SHI Category", all_shi, default=all_shi, key="f_shi")

sel_health = st.sidebar.multiselect("Data Health", ["RED", "AMBER", "GREEN"],
                                    default=["RED", "AMBER", "GREEN"], key="f_health")

# ── apply filters ─────────────────────────────────────────────────────────────
def filt(df):
    f = df.copy()
    # only filter when user has narrowed down (not default all-selected)
    if sel_cat    != all_cats  and "miniDC_category" in f.columns: f = f[f["miniDC_category"].isin(sel_cat)]
    if sel_l2     != all_l2   and "L2_category"     in f.columns: f = f[f["L2_category"].isin(sel_l2)]
    if sel_ref    != all_ref  and "ref_code"        in f.columns: f = f[f["ref_code"].isin(sel_ref)]
    if sel_fn     != all_fn   and "filename"        in f.columns: f = f[f["filename"].isin(sel_fn)]
    if sel_shi    != all_shi  and "shi_category"    in f.columns: f = f[f["shi_category"].isin(sel_shi)]
    if sel_health != ["RED", "AMBER", "GREEN"] and "data_health" in f.columns:
        f = f[f["data_health"].isin(sel_health)]
    return f

fs = filt(summary)
active = set(fs["ref_code"].dropna().unique()) if "ref_code" in fs.columns else set()

def filt_ref(df):
    if active and "ref_code" in df.columns:
        return df[df["ref_code"].isin(active)].copy()
    return df.copy()

ffr  = filt_ref(filereg)
fym  = filt_ref(ym)
fcol = filt_ref(col)
fan  = filt_ref(anom)


# ══════════════════════════════════════════════════════════════════════════════
# TABS
# ══════════════════════════════════════════════════════════════════════════════
t_sum, t_fr, t_ym, t_col, t_an = st.tabs([
    "📋 Summary", "📁 File Registry", "📅 Yearmonth Stats",
    "🔢 Column Stats", "🚨 Anomalies",
])


# ══════════════════════════════════════════════════════════════════════════════
# TAB 1 — SUMMARY
# ══════════════════════════════════════════════════════════════════════════════
with t_sum:
    st.header("Overall Summary")

    total_tables = len(fs)
    total_files  = fs["total_files"].sum()       if "total_files"       in fs.columns else ffr.shape[0]
    total_rows   = fs["total_rows"].sum()         if "total_rows"        in fs.columns else 0
    total_size   = fs["total_size_bytes"].sum()   if "total_size_bytes"  in fs.columns else 0
    total_cols   = fs["col_count"].sum()          if "col_count"         in fs.columns else 0
    total_anom   = fs["anomaly_total"].sum()      if "anomaly_total"     in fs.columns else 0
    n_red        = (fs["data_health"] == "RED").sum()   if "data_health" in fs.columns else 0
    n_amber      = (fs["data_health"] == "AMBER").sum() if "data_health" in fs.columns else 0
    n_green      = (fs["data_health"] == "GREEN").sum() if "data_health" in fs.columns else 0

    c1, c2, c3, c4, c5, c6, c7, c8, c9 = st.columns(9)
    c1.metric("Datasets",      fmt_num(total_tables))
    c2.metric("Total Files",   fmt_num(total_files))
    c3.metric("Total Rows",    fmt_num(total_rows))
    c4.metric("Total Columns", fmt_num(total_cols))
    c5.metric("Total Size",    fmt_bytes(total_size))
    c6.metric("Anomalies",     fmt_num(total_anom))
    c7.metric("🔴 RED",        int(n_red))
    c8.metric("🟠 AMBER",      int(n_amber))
    c9.metric("🟢 GREEN",      int(n_green))

    st.markdown("---")
    st.subheader("Health Distribution")
    if "data_health" in fs.columns and not fs.empty:
        hc = fs["data_health"].value_counts().reindex(["RED", "AMBER", "GREEN"], fill_value=0)
        st.bar_chart(hc)

    st.markdown("---")
    st.subheader("Dataset Table")
    disp_cols = [
        "miniDC_category", "L2_category", "ref_code", "shi_category", "filename",
        "dataset_description", "total_files", "total_rows", "col_count",
        "high_null_cols", "medium_null_cols",
        "anomaly_total", "anomaly_high", "anomaly_medium",
        "top_anomaly_checks", "data_health",
    ]
    show = [c for c in disp_cols if c in fs.columns]
    if show:
        st.dataframe(style_col(fs[show], "data_health", color_health),
                     use_container_width=True, height=450)
    else:
        st.info("No summary data for current filters.")

    st.markdown("---")
    st.subheader("Dataset Detail")
    refs = sorted(fs["ref_code"].dropna().unique()) if "ref_code" in fs.columns else []
    if refs:
        sel_drill = st.selectbox("Select ref_code", refs, key="drill")
        row = fs[fs["ref_code"] == sel_drill].iloc[0]
        d1, d2, d3 = st.columns(3)
        with d1:
            for lbl, key in [("ref_code", "ref_code"), ("shi_category", "shi_category"),
                              ("miniDC_category", "miniDC_category"), ("L2_category", "L2_category"),
                              ("Filename", "filename"), ("Description", "dataset_description")]:
                st.markdown(f"**{lbl}:** {row.get(key, '—')}")
        with d2:
            for lbl, key in [("Total Files", "total_files"), ("Total Rows", "total_rows"),
                              ("Columns", "col_count"), ("High Null Cols", "high_null_cols"),
                              ("Medium Null Cols", "medium_null_cols")]:
                st.markdown(f"**{lbl}:** {fmt_num(row.get(key))}")
        with d3:
            hv = str(row.get("data_health", "—")).upper()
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

    st.markdown("---")
    st.subheader("⬇️ Download")
    dl = {"Summary": fs, "File Registry": ffr, "Yearmonth Stats": fym,
          "Column Stats": fcol, "Anomalies": fan}
    z1, z2 = st.columns(2)
    with z1:
        st.download_button("📥 ZIP (CSVs)", to_zip(dl),
                           "trust_catalog.zip", "application/zip")
    with z2:
        xl = to_excel(dl)
        if xl:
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

        size_col = ("size_bytes" if "size_bytes" in ffr.columns
                    else "total_size_bytes" if "total_size_bytes" in ffr.columns else None)
        if size_col and "ref_code" in ffr.columns:
            sz = ffr.groupby("ref_code")[size_col].sum().sort_values(ascending=False).head(30)
            st.subheader("Top 30 Datasets by Size")
            st.bar_chart(sz)

        st.markdown("---")
        st.dataframe(ffr, use_container_width=True, height=500)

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

            if "yearmonth" in yms.columns:
                yms["yearmonth"] = yms["yearmonth"].astype(str).str.strip()

                # real dated rows (YYYYMM) for YoY pivot
                dated = yms[yms["yearmonth"].str.match(r"^\d{6}$")].copy()
                dated = dated.sort_values("yearmonth")

                # all rows for full timeline — UNKNOWN sorts to end
                yms["ym_label"] = yms["yearmonth"].replace({"nan": "UNKNOWN", "": "UNKNOWN"}).fillna("UNKNOWN")
                yms_sorted = yms.sort_values(
                    "ym_label",
                    key=lambda s: s.map(lambda v: ("1" + v) if v[:4].isdigit() else ("2" + v))
                )

                if not dated.empty and row_col:
                    dated["year"]  = dated["yearmonth"].str[:4]
                    dated["month"] = dated["yearmonth"].str[4:6]
                    pivot = (dated.pivot_table(index="month", columns="year",
                                               values=row_col, aggfunc="sum").sort_index())
                    st.subheader(f"Row Count by Month — Year on Year ({sel_ymr})")
                    st.line_chart(pivot)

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
        st.dataframe(fym, use_container_width=True, height=400)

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

            if name_col and "null_pct" in cs.columns:
                st.subheader(f"Null % per Column — {sel_csr}")
                st.bar_chart(cs.set_index(name_col)[["null_pct"]].sort_values("null_pct", ascending=False))

            if name_col and "distinct_count" in cs.columns:
                st.subheader(f"Distinct Count per Column — {sel_csr}")
                st.bar_chart(cs.set_index(name_col)[["distinct_count"]].sort_values("distinct_count", ascending=False))

        st.markdown("---")
        st.dataframe(fcol, use_container_width=True, height=400)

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
        sev_sel   = ac1.multiselect("Severity", ["HIGH", "MEDIUM"],
                                    default=["HIGH", "MEDIUM"], key="asev")
        check_opts = sorted(fan["check_name"].dropna().unique()) if "check_name" in fan.columns else []
        chk_sel   = ac2.multiselect("Check Name", check_opts, default=check_opts, key="achk")

        av = fan.copy()
        if sev_sel and "severity"   in av.columns: av = av[av["severity"].isin(sev_sel)]
        if chk_sel and "check_name" in av.columns: av = av[av["check_name"].isin(chk_sel)]

        if "severity" in av.columns:
            av = (av.assign(_o=av["severity"].map({"HIGH": 0, "MEDIUM": 1}))
                    .sort_values("_o").drop(columns="_o"))

        st.markdown(f"**{len(av)} anomalies** shown")

        if "check_name" in av.columns and "severity" in av.columns:
            st.subheader("Anomaly Count by Check × Severity")
            st.bar_chart(av.groupby(["check_name", "severity"]).size().unstack(fill_value=0))

        st.markdown("---")
        acols = [c for c in ["ref_code", "shi_category", "check_name", "severity",
                              "scope", "dimension", "detail"] if c in av.columns]
        if acols:
            st.dataframe(style_col(av[acols], "severity", color_severity),
                         use_container_width=True, height=500)

    st.download_button("📥 Download (ZIP)", to_zip({"Anomalies": fan}),
                       "anomalies.zip", "application/zip")
