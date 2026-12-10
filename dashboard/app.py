"""Phase 8: PulseLake monitoring dashboard (Streamlit).

Run: streamlit run dashboard/app.py
"""
from __future__ import annotations

import pandas as pd
import psycopg
import streamlit as st
from pymongo import MongoClient

from pulselake import config

st.set_page_config(page_title="PulseLake", layout="wide")


@st.cache_resource
def mongo():
    return MongoClient(config.MONGO_URI)[config.MONGO_DB]


@st.cache_data(ttl=60)
def query(sql: str, params: tuple = ()) -> pd.DataFrame:
    with psycopg.connect(config.warehouse_dsn()) as conn:
        cur = conn.execute(sql, params)
        cols = [c.name for c in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)


st.title("PulseLake")
st.caption("GitHub activity data platform: pipeline health, volume, trends and anomaly alerts")

health, volume, trending, alerts = st.tabs(["Pipeline health", "Volume", "Trending repos", "Alerts"])

with health:
    runs = query("""
        SELECT run_id, event_date, event_hour, started_at, duration_s, rows_in, rows_good,
               rows_bad, facts_inserted, quarantine_rate, status, notes
        FROM warehouse.mart_pipeline_runs ORDER BY event_date DESC, event_hour DESC LIMIT 500""")
    if runs.empty:
        st.info("No pipeline runs yet. Trigger the gharchive_hourly DAG in Airflow.")
    else:
        latest = runs.iloc[0]
        lag = pd.Timestamp.now(tz="UTC") - (pd.Timestamp(latest.event_date, tz="UTC")
                                             + pd.Timedelta(hours=int(latest.event_hour) + 1))
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Latest hour loaded", f"{latest.event_date} {int(latest.event_hour):02d}:00 UTC")
        c2.metric("Freshness lag", f"{lag.total_seconds() / 3600:.1f} h")
        c3.metric("Failed runs (last 500)", int((runs.status == "failed").sum()))
        c4.metric("Median run time", f"{runs.duration_s.astype(float).median():.0f} s")
        if lag > pd.Timedelta(hours=3):
            st.warning("Data is more than 3 hours stale.")

        trend = runs.sort_values(["event_date", "event_hour"]).assign(
            hour=lambda d: pd.to_datetime(d.event_date.astype(str)) + pd.to_timedelta(d.event_hour, unit="h"))
        st.subheader("Quarantine rate per hour")
        st.line_chart(trend.set_index("hour")["quarantine_rate"].astype(float))
        st.subheader("Recent runs")
        st.dataframe(runs.head(48), use_container_width=True, hide_index=True)

with volume:
    vol = query("""
        SELECT d.full_date + make_interval(hours => f.event_hour) AS hour, t.event_type, COUNT(*) AS events
        FROM warehouse.fact_events f
        JOIN warehouse.dim_date d USING (date_key)
        JOIN warehouse.dim_event_type t USING (event_type_key)
        WHERE d.full_date >= (SELECT MAX(full_date) FROM warehouse.dim_date d2
                              JOIN warehouse.fact_events f2 USING (date_key)) - 7
        GROUP BY 1, 2 ORDER BY 1""")
    if vol.empty:
        st.info("No events loaded yet.")
    else:
        top_types = vol.groupby("event_type").events.sum().nlargest(6).index
        pivot = (vol[vol.event_type.isin(top_types)]
                 .pivot_table(index="hour", columns="event_type", values="events", fill_value=0))
        st.subheader("Events per hour, top 6 event types, last 7 days loaded")
        st.line_chart(pivot)

with trending:
    days = query("SELECT DISTINCT date_key FROM warehouse.mart_trending_repos ORDER BY 1 DESC LIMIT 30")
    if days.empty:
        st.info("No trending data yet.")
    else:
        day = st.selectbox("Day", days.date_key.tolist())
        top = query("""SELECT rank, repo_name, stars_today, avg_stars_7d, growth_ratio
                       FROM warehouse.mart_trending_repos WHERE date_key = %s ORDER BY rank LIMIT 25""",
                    (int(day),))
        st.dataframe(top, use_container_width=True, hide_index=True)

with alerts:
    status = st.radio("Status", ["open", "reviewed", "false_positive"], horizontal=True)
    docs = list(mongo()["anomaly_alerts"].find({"status": status}).sort("window_end", -1).limit(200))
    if not docs:
        st.info(f"No {status} alerts.")
    for doc in docs:
        label = f"{doc['rule']} · {doc.get('entity_name')} · count {doc.get('count')} · {doc.get('window_end')}"
        with st.expander(label):
            st.json({k: str(v) for k, v in doc.items()})
            if status == "open":
                a, b = st.columns(2)
                if a.button("Mark reviewed", key=f"r{doc['_id']}"):
                    mongo()["anomaly_alerts"].update_one({"_id": doc["_id"]}, {"$set": {"status": "reviewed"}})
                    st.rerun()
                if b.button("False positive", key=f"f{doc['_id']}"):
                    mongo()["anomaly_alerts"].update_one({"_id": doc["_id"]}, {"$set": {"status": "false_positive"}})
                    st.rerun()
    counts = list(mongo()["anomaly_alerts"].aggregate([{"$group": {"_id": {"rule": "$rule", "status": "$status"},
                                                                   "n": {"$sum": 1}}}]))
    if counts:
        table = pd.DataFrame([{**c["_id"], "alerts": c["n"]} for c in counts]).pivot_table(
            index="rule", columns="status", values="alerts", fill_value=0)
        if {"reviewed", "false_positive"} <= set(table.columns):
            table["precision"] = (table["reviewed"] / (table["reviewed"] + table["false_positive"])).round(2)
        st.subheader("Alert labels by rule")
        st.dataframe(table, use_container_width=True)
