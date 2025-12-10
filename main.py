import streamlit as st
import pandas as pd
from datetime import datetime, timedelta
from snowflake.snowpark import Session

# ============================================================
# SNOWFLAKE CONNECTION
# ============================================================
connection_parameters = {
    "account": "HomeAdvisor",
    "user": "zakir.pasha@HOMEADVISOR.COM",
    "authenticator": "externalbrowser",
    "role": "PROD_MGT",
    "warehouse": "PROD_MGT_FASTER",
    "database": "RPT",
    "schema": "REPORTS"
}

session = Session.builder.configs(connection_parameters).create()

# ============================================================
# STREAMLIT CONFIG
# ============================================================
st.set_page_config(page_title="AngiAnalyst", layout="centered")
st.title("🧠 AngiAnalyst")
st.write("Validate metric changes and prepare RCA inputs automatically.")

st.markdown("---")

# ============================================================
# HELPER FUNCTIONS
# ============================================================

def get_comparison_windows(timeframe, selected_date):
    """Generate comparison windows based on timeframe + selected end date."""
    if timeframe == "Day over Day":
        current_start = selected_date
        current_end = selected_date
        previous_start = selected_date - timedelta(days=1)
        previous_end = previous_start

    elif timeframe == "Week over Week":
        # Monday is weekday() == 0
        current_week_start = selected_date - timedelta(days=selected_date.weekday())
        current_week_end = selected_date

        previous_week_start = current_week_start - timedelta(days=7)
        previous_week_end = current_week_end - timedelta(days=7)

        current_start, current_end = current_week_start, current_week_end
        previous_start, previous_end = previous_week_start, previous_week_end

    elif timeframe == "Month over Month":
        current_start = selected_date.replace(day=1)
        current_end = selected_date

        previous_end = current_start - timedelta(days=1)
        previous_start = previous_end.replace(day=1)

    return {
        "current_start": current_start,
        "current_end": current_end,
        "previous_start": previous_start,
        "previous_end": previous_end
    }


def build_lvr_query(start_date, end_date):
    """Build SQL to compute daily LVR."""
    return f"""
        select 
            date(create_datetime) as date,
            count(distinct case when lead_viewed_fg = 'Y' then lead_id end) as viewed_leads,
            count(distinct lead_id) as total_leads,
            count(distinct case when lead_viewed_fg = 'Y' then lead_id end)*1.0 
                / count(distinct lead_id) as lead_view_rate
        from rpt.reports.f_lead
        where date(create_datetime) between '{start_date}' and '{end_date}'
        group by 1
        order by 1;
    """


def compute_lvr(df):
    """Compute aggregated LVR across a date window."""
    df = df.rename(columns=str.upper)
    total_viewed = df["VIEWED_LEADS"].sum()
    total_leads = df["TOTAL_LEADS"].sum()
    if total_leads == 0:
        return 0
    return total_viewed / total_leads


def check_freshness(selected_date):
    """
    Checks whether data exists for the selected end date.
    Returns: (is_fresh, max_available_date)
    """
    q = """
        select max(date(create_datetime)) as max_date
        from rpt.reports.f_lead;
    """
    df = session.sql(q).to_pandas()
    max_date = pd.to_datetime(df.iloc[0]["MAX_DATE"]).date()

    is_fresh = max_date >= selected_date
    return is_fresh, max_date


def check_completeness(df, start_date, end_date):
    """
    Validates daily completeness AND numerator/denominator sanity.
    Returns warnings list.
    """
    warnings = []

    df = df.rename(columns=str.upper)
    df["DATE"] = pd.to_datetime(df["DATE"])

    expected = pd.date_range(start=start_date, end=end_date, freq="D")
    actual = set(df["DATE"])

    # ------------------------------------------------------------
    # Missing dates
    # ------------------------------------------------------------
    missing = [d for d in expected if d not in actual]
    if missing:
        warnings.append(f"Missing dates: {[d.strftime('%Y-%m-%d') for d in missing]}")

    # ------------------------------------------------------------
    # Duplicate dates
    # ------------------------------------------------------------
    dupes = df["DATE"].duplicated().sum()
    if dupes > 0:
        warnings.append(f"Duplicate date rows: {dupes}")

    # ------------------------------------------------------------
    # Zero-value anomalies
    # ------------------------------------------------------------
    zero_view = df[df["VIEWED_LEADS"] == 0]["DATE"].dt.strftime('%Y-%m-%d').tolist()
    zero_total = df[df["TOTAL_LEADS"] == 0]["DATE"].dt.strftime('%Y-%m-%d').tolist()

    if zero_view:
        warnings.append(f"Zero viewed leads on: {zero_view}")

    if zero_total:
        warnings.append(f"Zero total leads on: {zero_total}")

    # ------------------------------------------------------------
    # Impossible values
    # ------------------------------------------------------------
    invalid_rows = df[df["VIEWED_LEADS"] > df["TOTAL_LEADS"]]
    if not invalid_rows.empty:
        bad_dates = invalid_rows["DATE"].dt.strftime('%Y-%m-%d').tolist()
        warnings.append(f"Viewed > total leads on: {bad_dates}")

    negative_rows = df[(df["VIEWED_LEADS"] < 0) | (df["TOTAL_LEADS"] < 0)]
    if not negative_rows.empty:
        warnings.append("Negative numerator/denominator values found.")

    # ------------------------------------------------------------
    # Volume anomalies (median-based)
    # ------------------------------------------------------------
    median_total = df["TOTAL_LEADS"].median()
    median_viewed = df["VIEWED_LEADS"].median()

    if median_total > 0:
        spike_days = df[df["TOTAL_LEADS"] > median_total * 2]["DATE"].dt.strftime('%Y-%m-%d').tolist()
        if spike_days:
            warnings.append(f"Total leads spiked >2x on: {spike_days}")

    if median_viewed > 0:
        crash_days = df[df["VIEWED_LEADS"] < median_viewed * 0.5]["DATE"].dt.strftime('%Y-%m-%d').tolist()
        if crash_days:
            warnings.append(f"Viewed leads dropped >50% on: {crash_days}")

    return warnings


# ---------- RCA HELPERS ----------

def build_rca_query(start_date, end_date):
    """Build SQL to compute LVR inputs joined to unified flags for RCA."""
    return f"""
        select 
            date(a.create_datetime) as date,
            a.sp_id,
            case when b.migrated_pro_flag = 1 then 'Migrated' else 'Non-Migrated' end as migrated_pro_flag,
            b.package_type_bucket,
            count(distinct case when a.lead_viewed_fg = 'Y' then a.lead_id end) as viewed_leads,
            count(distinct a.lead_id) as total_leads
        from rpt.reports.f_lead a
        left join rpt.reports.f_unified_daily_flags b
            on date(a.create_datetime) = b.d_date
            and a.sp_id = b.sp_id
            and b.biz_id = 'LEADS'
        where date(a.create_datetime) between '{start_date}' and '{end_date}'
        group by all
        order by 1;
    """


def rca_by_dimension(df, dimension):
    """
    Compute aggregated viewed_leads, total_leads and LVR by a given dimension.
    """
    df = df.rename(columns=str.upper)
    if dimension not in df.columns:
        # Avoid crashing if dimension missing; return empty
        return pd.DataFrame(columns=[dimension, "viewed_leads", "total_leads", "lvr"])

    grouped = df.groupby(dimension, dropna=False).agg(
        viewed_leads=("VIEWED_LEADS", "sum"),
        total_leads=("TOTAL_LEADS", "sum")
    ).reset_index()

    grouped["lvr"] = grouped["viewed_leads"] / grouped["total_leads"]
    return grouped


def merge_rca(current_df, previous_df, dimension):
    """
    Merge current vs previous RCA for a dimension and compute changes.
    """
    curr = rca_by_dimension(current_df, dimension)
    prev = rca_by_dimension(previous_df, dimension)

    if curr.empty or prev.empty:
        return pd.DataFrame(columns=[dimension, "lvr_curr", "lvr_prev", "lvr_change", "pct_change"])

    merged = curr.merge(prev, on=dimension, suffixes=("_curr", "_prev"))

    merged["lvr_change"] = merged["lvr_curr"] - merged["lvr_prev"]
    merged["pct_change"] = (merged["lvr_change"] / merged["lvr_prev"]) * 100

    # Sort by % change ascending (biggest drops first)
    merged = merged.sort_values("pct_change")

    return merged


# ============================================================
# STREAMLIT UI
# ============================================================

st.header("Metric Selection")

metric_name = st.selectbox("Metric Name", ["Lead View Rate"])
timeframe = st.selectbox("Comparison Window", ["Day over Day", "Week over Week", "Month over Month"])
selected_date = st.date_input("Select the ending date for analysis", value=datetime.today())

metric_change_reported = st.text_input(
    "Stakeholder reported % change (optional)",
    placeholder="-18%"
)

st.markdown("---")

# ============================================================
# VALIDATION + RCA PROCESS
# ============================================================

if st.button("Validate Metric Drop"):

    st.subheader("🧪 Data Completeness Checks")
    
    # 1 — Determine Comparison Windows
    windows = get_comparison_windows(timeframe, selected_date)
    cs, ce = windows["current_start"], windows["current_end"]
    ps, pe = windows["previous_start"], windows["previous_end"]

    st.write(f"**Current Window:** {cs} → {ce}")
    st.write(f"**Previous Window:** {ps} → {pe}")

    # 2 — Build & Execute LVR Queries
    q_current = build_lvr_query(cs, ce)
    q_previous = build_lvr_query(ps, pe)

    df_current = session.sql(q_current).to_pandas()
    df_previous = session.sql(q_previous).to_pandas()
    
    is_fresh, max_data_date = check_freshness(selected_date)

    if not is_fresh:
        st.error(
            f"Data is only available through **{max_data_date}**, "
            f"but you selected **{selected_date}**. "
            "The last day is incomplete or not loaded."
        )
        st.stop()
    else:
        st.success(f"Data freshness validated. Latest available date: {max_data_date}")

    warnings_current = check_completeness(df_current, cs, ce)
    warnings_previous = check_completeness(df_previous, ps, pe)

    if not warnings_current and not warnings_previous:
        st.success("All dates present and values pass sanity checks.")
    else:
        if warnings_current:
            st.warning(f"Current window issues: {warnings_current}")
        if warnings_previous:
            st.warning(f"Previous window issues: {warnings_previous}")

    with st.expander("What does the Data Completeness Check do?"):
        st.markdown("""
        - **Checks for missing dates** — ensures every expected day has data.  
        - **Checks for zero-value days** — flags days where viewed or total leads are 0.  
        - **Checks for duplicate dates** — ensures one row per day.  
        - **Validates numerator ≤ denominator** — prevents impossible metrics.  
        - **Checks for volume anomalies** — catches sudden spikes or crashes.  
        """)

    # 4 — Compute LVR
    current_lvr = compute_lvr(df_current)
    previous_lvr = compute_lvr(df_previous)
    pct_change = (current_lvr - previous_lvr) / previous_lvr * 100 if previous_lvr != 0 else 0

    st.markdown("### 📈 Metric Results")
    st.write(f"**Current LVR:** {current_lvr*100:.2f}%")
    st.write(f"**Previous LVR:** {previous_lvr*100:.2f}%")
    st.write(f"**Actual % Change:** {pct_change:.2f}%")


    # 5 — Validate Stakeholder Report
    if metric_change_reported:
        try:
            reported_val = float(metric_change_reported.replace("%", "").strip())
            diff = abs(reported_val - pct_change)

            if diff < 1.0:
                st.success(f"Stakeholder report ({reported_val}%) is accurate within ±1%.")
            else:
                st.warning(
                    f"Stakeholder reported {reported_val}%, "
                    f"but actual change is {pct_change:.2f}%."
                )

        except Exception:
            st.error("Could not parse stakeholder-reported value.")

    # ============================================================
    # RCA SECTION
    # ============================================================
    st.markdown("## 🔍 RCA Breakdown")
    st.caption("Analyzing which segments (Pro Type, Package Type, State) drove the change in Lead View Rate.")

    def summarize_rca(merged_df, dimension_label):
        """
        Produce a natural-language summary from an RCA merged dataframe.
        """
        if merged_df.empty:
            return f"No data available for {dimension_label}."
    
        lines = []
        for _, row in merged_df.iterrows():
            dim_value = row[dimension_label]
    
            lvr_prev = row.get("lvr_prev", None)
            lvr_curr = row.get("lvr_curr", None)
            pct_change = row.get("pct_change", None)
    
            if lvr_prev is None or lvr_curr is None:
                continue
    
            lines.append(
                f"- **{dim_value}**: LVR changed from **{lvr_prev*100:.2f}% → {lvr_curr*100:.2f}%** "
                f"({pct_change:.2f}%)."
            )
    
        return "\n".join(lines)
        
    # 6 — Run RCA Queries
    df_rca_current = session.sql(build_rca_query(cs, ce)).to_pandas()
    df_rca_previous = session.sql(build_rca_query(ps, pe)).to_pandas()

    # --- Pro Type RCA ---
    st.subheader("Pro Type RCA (Migrated Pro)")
    pro_type_rca = merge_rca(df_rca_current, df_rca_previous, "MIGRATED_PRO_FLAG")
    
    # Summary
    st.markdown("### Summary")
    st.markdown(summarize_rca(pro_type_rca, "MIGRATED_PRO_FLAG"))
    
    # Detailed table
    st.markdown("### Breakdown Table")
    st.dataframe(pro_type_rca)


    st.subheader("Package Type RCA (package_type_bucket)")
    package_rca = merge_rca(df_rca_current, df_rca_previous, "PACKAGE_TYPE_BUCKET")
    
    st.markdown("### Summary")
    st.markdown(summarize_rca(package_rca, "PACKAGE_TYPE_BUCKET"))
    
    st.markdown("### Breakdown Table")
    st.dataframe(package_rca)


    # ============================================================
    # SHOW BACKEND QUERIES (TRANSPARENCY)
    # ============================================================
    with st.expander("📜 Here's How I Checked (SQL Queries Used)"):
        st.markdown("### 🔹 Current Window LVR Query")
        st.code(q_current, language="sql")

        st.markdown("### 🔹 Previous Window LVR Query")
        st.code(q_previous, language="sql")

        st.markdown("### 🔹 RCA Query Template")
        st.code(build_rca_query(cs, ce), language="sql")

    st.markdown("---")
    st.write("Next up: add contribution calculations & GPT reasoning for a human-style summary.")
