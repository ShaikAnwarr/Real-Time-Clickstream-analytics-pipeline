# dashboard/app.py
import os
import streamlit as st
import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError
import urllib.parse
from typing import Optional

st.set_page_config(page_title="Real-Time Clickstream KPIs", layout="wide")

# --- Config / env ---
PG_HOST = os.environ.get("POSTGRES_HOST", "localhost")
PG_PORT = os.environ.get("POSTGRES_PORT", "5432")
PG_DB = os.environ.get("POSTGRES_DB", "clickstream")
PG_USER = os.environ.get("POSTGRES_USER", "postgres")
PG_PASS = os.environ.get("POSTGRES_PASSWORD", "postgres")

CACHE_TTL = 5  # seconds for st.cache_data

def make_engine():
    password = urllib.parse.quote_plus(PG_PASS or "")
    url = f"postgresql://{PG_USER}:{password}@{PG_HOST}:{PG_PORT}/{PG_DB}"
    return create_engine(url, connect_args={})

@st.cache_data(ttl=CACHE_TTL)
def read_table_sample(_engine, table_name: str, limit: int = 5) -> (Optional[pd.DataFrame], Optional[str]):
    """Return (df, error). df may be empty DataFrame or None on error.
       error is None on success, or a short error string."""
    try:
        with _engine.connect() as conn:
            exists = conn.execute(text("SELECT to_regclass(:t)"), {"t": table_name}).scalar()
            if not exists:
                return None, f"table '{table_name}' not found"
            q = text(f"SELECT * FROM {table_name} ORDER BY 1 DESC LIMIT :limit")
            df = pd.read_sql(q, conn, params={"limit": limit})
            return df, None
    except SQLAlchemyError as e:
        return None, f"DB error: {str(e).splitlines()[0]}"
    except Exception as e:
        return None, f"unexpected: {e}"

def run_db_diagnostics(engine):
    """Return diagnostics dict with table list, counts, samples and any errors."""
    out = {"tables": [], "results": {}, "errors": []}
    try:
        with engine.connect() as conn:
            rows = conn.execute(text(
                "SELECT table_name FROM information_schema.tables WHERE table_schema='public' ORDER BY table_name"
            )).fetchall()
            table_names = [r[0] for r in rows]
            out["tables"] = table_names
            for tbl in ("active_users","top_products","conversion_rates"):
                try:
                    exists = conn.execute(text("SELECT to_regclass(:t)"), {"t": tbl}).scalar()
                    if not exists:
                        out["results"][tbl] = {"exists": False, "count": 0, "sample": []}
                        continue
                    cnt = conn.execute(text(f"SELECT COUNT(*) FROM {tbl}")).scalar()
                    sample = conn.execute(text(f"SELECT * FROM {tbl} ORDER BY 1 DESC LIMIT 5")).fetchall()
                    cols = [c for c in conn.execute(text(f"SELECT column_name FROM information_schema.columns WHERE table_name=:t ORDER BY ordinal_position"), {"t": tbl}).fetchall()]
                    # cols returns list of single-tuple rows; flatten if available
                    try:
                        col_names = [c[0] for c in cols]
                    except Exception:
                        col_names = []
                    sample_df = pd.DataFrame(sample, columns=col_names) if sample and col_names else pd.DataFrame(sample)
                    out["results"][tbl] = {"exists": True, "count": int(cnt), "sample": sample_df}
                except Exception as e:
                    out["results"][tbl] = {"exists": False, "error": str(e).splitlines()[0]}
    except Exception as e:
        out["errors"].append(str(e).splitlines()[0])
    return out

def small_kpi_box(title: str, value: str, subtitle: Optional[str] = None):
    st.markdown(f"### {title}")
    st.markdown(f"#### {value}")
    if subtitle:
        st.caption(subtitle)

# --- UI ---
st.title("Real-Time Clickstream KPIs")

engine = None
db_error = None
try:
    engine = make_engine()
    # quick sanity check
    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))
except Exception as e:
    engine = None
    db_error = str(e)

if db_error:
    st.error(f"Postgres connection error — check env and DB. {db_error}")
    st.info("Set POSTGRES_* env vars and ensure the database is running. Example defaults are used by the generator/spark scripts.")
    st.stop()

col1, col2, col3 = st.columns([1,1,1])

# ACTIVE USERS (latest minute)
with col1:
    st.subheader("Active Users (latest minute)")
    df_active, err = read_table_sample(engine, "active_users", limit=1)
    if err:
        st.warning(f"Active users data not available: {err}")
    else:
        if df_active is None or df_active.empty:
            st.info("Waiting for new data from Spark...")
        else:
            # show numeric if possible
            try:
                latest = df_active.iloc[0]
                if "active_users" in df_active.columns:
                    st.metric(label="Active users (last minute)", value=int(latest["active_users"]))
                else:
                    st.write(df_active)
            except Exception:
                st.write(df_active)

# CONVERSION RATE (latest window)
with col2:
    st.subheader("Conversion Rate (latest window)")
    df_conv, err = read_table_sample(engine, "conversion_rates", limit=1)
    if err:
        st.warning(f"Conversion rates data not available: {err}")
    else:
        if df_conv is None or df_conv.empty:
            st.info("Waiting for new data from Spark...")
        else:
            if "conversion_rate" in df_conv.columns:
                val = df_conv.iloc[0].get("conversion_rate", None)
                if val is None:
                    st.info("Waiting for new data from Spark...")
                else:
                    st.metric(label="Conversion rate (latest window)", value=f"{val:.2%}")
            else:
                st.write(df_conv)

# TOP PRODUCT (by views)
with col3:
    st.subheader("Top Product (by views)")
    df_top, err = read_table_sample(engine, "top_products", limit=1)
    if err:
        st.warning(f"Top products data not available: {err}")
    else:
        if df_top is None or df_top.empty:
            st.info("Waiting for new data from Spark...")
        else:
            first = df_top.iloc[0]
            prod = first.get("product_id", "<unknown>") if "product_id" in df_top.columns else "<unknown>"
            views = first.get("views", None) if "views" in df_top.columns else None
            if views is None:
                st.write(df_top)
            else:
                st.metric(label="Top product (by views)", value=str(prod), delta=int(views))

st.markdown("---")
st.header("Top Products (most recent windows)")
df_top_list, err_top = read_table_sample(engine, "top_products", limit=10)
if err_top:
    st.warning(f"Top products not accessible: {err_top}")
else:
    if df_top_list is None or df_top_list.empty:
        st.info("Waiting for new data from Spark...")
    else:
        st.dataframe(df_top_list)

# Diagnostics + button
with st.expander("Diagnostics / DB info (click to open)"):
    st.write(f"Postgres host: `{PG_HOST}`  port: `{PG_PORT}`  db: `{PG_DB}`")
    st.caption("If you see 'Waiting for new data from Spark...' but spark is running, click 'Run DB diagnostics' below to inspect tables and samples.")
    if st.button("Run DB diagnostics"):
        with st.spinner("Running DB diagnostics..."):
            diag = run_db_diagnostics(engine)
        if diag["errors"]:
            st.error("Diagnostics errors: " + "; ".join(diag["errors"]))
        st.subheader("Tables in public schema")
        if diag["tables"]:
            for t in diag["tables"]:
                st.write(" - " + t)
        else:
            st.write("No tables found in public schema.")

        st.subheader("KPI table checks")
        for tbl, info in diag["results"].items():
            st.markdown(f"**{tbl}**")
            if not info.get("exists", False):
                if "error" in info:
                    st.warning(f"Error accessing table: {info['error']}")
                else:
                    st.info("Table not found.")
                continue
            st.write(f"Row count: {info.get('count', 0)}")
            sample = info.get("sample")
            if isinstance(sample, pd.DataFrame):
                if sample.empty:
                    st.info("Waiting for new data from Spark... (table exists but has no rows)")
                else:
                    st.write("Sample rows:")
                    st.dataframe(sample)
            else:
                st.write("No sample available.")

    # also show the raw connection test
    try:
        with engine.connect() as conn:
            v = conn.execute(text("SELECT version()")).scalar()
            st.caption("DB version: " + str(v))
    except Exception as e:
        st.write("Connection test failed:", str(e))
