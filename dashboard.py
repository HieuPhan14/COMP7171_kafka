"""Live dashboard: streamlit run dashboard.py"""
import json
import sqlite3
import time

import altair as alt
import pandas as pd
import streamlit as st

from common import DB_PATH, LagReader, TOPIC, connect_db

BLUE, ORANGE, AQUA = "#257de0", "#f47230", "#00b894"
PART_COLORS = alt.Scale(domain=["p0", "p1", "p2"], range=[BLUE, ORANGE, AQUA])

st.set_page_config(page_title="Live Wikipedia edits via Kafka", layout="wide")
connect_db().close()  # make sure the tables exist


@st.cache_resource
def lag_reader(group: str) -> LagReader:
    return LagReader(group)


def q(sql: str, params=()) -> pd.DataFrame:
    with sqlite3.connect(DB_PATH, timeout=10) as conn:
        return pd.read_sql_query(sql, conn, params=params)


groups = q("SELECT DISTINCT grp FROM edits UNION SELECT DISTINCT grp FROM consumers")["grp"].tolist()
if "wiki-dashboard" not in groups:
    groups.insert(0, "wiki-dashboard")
with st.sidebar:
    group = st.selectbox("Consumer group", groups, index=groups.index("wiki-dashboard"))
    window = st.slider("Chart window (minutes)", 5, 60, 15)
    refresh = st.slider("Refresh every (s)", 1, 10, 3)

st.title("Live Wikipedia edits, streamed through Kafka")
st.caption(f"Wikimedia EventStreams â†’ producer â†’ Kafka topic `{TOPIC}` (3 partitions) â†’ "
           f"consumer group `{group}` â†’ SQLite â†’ this page")


@st.fragment(run_every=refresh)
def live():
    now = time.time()
    since = int(now - window * 60)

    # ---- consumer lag (sampled live from Kafka) ----
    total_lag = None
    try:
        rows = lag_reader(group).sample()
        with sqlite3.connect(DB_PATH, timeout=10) as conn:
            conn.executemany("INSERT INTO lag VALUES (?,?,?,?,?,?)",
                             [(now, group, r["partition"], r["end_offset"], r["committed"], r["lag"])
                              for r in rows])
        lags = [r["lag"] for r in rows if r["lag"] is not None]
        total_lag = sum(lags) if lags else None
    except Exception as e:  # Kafka down: keep the rest of the page working
        st.warning(f"Could not read lag from Kafka: {e}")

    last_min = q("SELECT COUNT(*) n, AVG(bot) b FROM edits WHERE grp=? AND consumed_ts>=?",
                 (group, now - 60)).iloc[0]
    total = q("SELECT COUNT(*) n FROM edits WHERE grp=?", (group,)).iloc[0]["n"]
    active = q("SELECT * FROM consumers WHERE grp=? AND last_seen>=? ORDER BY name",
               (group, now - 5))

    k = st.columns(5)
    k[0].metric("Edits consumed (total)", f"{int(total):,}")
    k[1].metric("Edits consumed, last 60 s", f"{int(last_min['n']):,}")
    k[2].metric("Bot share, last 60 s", f"{(last_min['b'] or 0) * 100:.0f}%")
    k[3].metric("Active consumers", len(active))
    k[4].metric("Consumer lag (messages)", "â€“" if total_lag is None else f"{total_lag:,}")

    # ---- edits per minute ----
    c1, c2 = st.columns([2, 1])
    epm = q("""SELECT (event_ts/60)*60 AS minute, COUNT(*) AS edits FROM edits
               WHERE grp=? AND event_ts>=? GROUP BY minute ORDER BY minute""", (group, since))
    with c1:
        st.subheader("Edits per minute")
        if epm.empty:
            st.info("No edits yet. Is the producer running, and a consumer in this group?")
        else:
            epm["minute"] = pd.to_datetime(epm["minute"], unit="s", utc=True).dt.tz_convert(None)
            st.altair_chart(
                alt.Chart(epm).mark_line(color=BLUE, strokeWidth=2, point=alt.OverlayMarkDef(size=40, color=BLUE))
                .encode(x=alt.X("minute:T", title=None),
                        y=alt.Y("edits:Q", title="edits / minute"),
                        tooltip=[alt.Tooltip("minute:T", format="%H:%M"), "edits:Q"]),
                width="stretch")

    bots = q("""SELECT CASE bot WHEN 1 THEN 'Bot' ELSE 'Human' END AS who, COUNT(*) AS edits
                FROM edits WHERE grp=? AND event_ts>=? GROUP BY who""", (group, since))
    with c2:
        st.subheader("Bot vs human")
        if not bots.empty:
            st.altair_chart(
                alt.Chart(bots).mark_bar(cornerRadiusEnd=4)
                .encode(x=alt.X("edits:Q", title="edits"), y=alt.Y("who:N", title=None),
                        color=alt.Color("who:N", scale=alt.Scale(domain=["Human", "Bot"], range=[BLUE, ORANGE]),
                                        legend=None),
                        tooltip=["who:N", "edits:Q"]),
                width="stretch")

    # ---- top wikis + partition distribution ----
    c3, c4 = st.columns([2, 1])
    top = q("""SELECT wiki, COUNT(*) AS edits FROM edits WHERE grp=? AND event_ts>=?
               GROUP BY wiki ORDER BY edits DESC LIMIT 10""", (group, since))
    with c3:
        st.subheader(f"Top 10 wikis (last {window} min)")
        if not top.empty:
            st.altair_chart(
                alt.Chart(top).mark_bar(color=BLUE, cornerRadiusEnd=4)
                .encode(x=alt.X("edits:Q"), y=alt.Y("wiki:N", sort="-x", title=None),
                        tooltip=["wiki:N", "edits:Q"]),
                width="stretch")

    parts = q("""SELECT 'p' || partition AS partition, COUNT(*) AS messages FROM edits
                 WHERE grp=? AND event_ts>=? GROUP BY partition""", (group, since))
    with c4:
        st.subheader("Messages per partition")
        st.caption("Key = wiki, so one busy wiki always lands in the same partition")
        if not parts.empty:
            st.altair_chart(
                alt.Chart(parts).mark_bar(cornerRadiusEnd=4)
                .encode(x=alt.X("partition:N", title=None, axis=alt.Axis(labelAngle=0)),
                        y=alt.Y("messages:Q"),
                        color=alt.Color("partition:N", scale=PART_COLORS, legend=None),
                        tooltip=["partition:N", "messages:Q"]),
                width="stretch")

    # ---- consumer group: who owns which partition, lag over time, rebalance log ----
    st.subheader(f"Consumer group `{group}`")
    c5, c6 = st.columns([1, 2])
    with c5:
        st.markdown("**Partition assignment (live)**")
        if active.empty:
            st.info("No active consumers in this group.")
        else:
            active["partitions"] = active["partitions"].map(lambda s: ", ".join(f"p{p}" for p in json.loads(s)) or "none")
            st.dataframe(active[["name", "partitions", "processed"]], hide_index=True, width="stretch")
        st.markdown("**Rebalance log**")
        reb = q("SELECT ts, consumer, action, partitions FROM rebalances WHERE grp=? ORDER BY ts DESC LIMIT 12",
                (group,))
        if not reb.empty:
            reb["ts"] = reb["ts"].map(lambda t: time.strftime("%H:%M:%S", time.localtime(t)))
            st.dataframe(reb, hide_index=True, width="stretch")
    with c6:
        st.markdown("**Consumer lag per partition**")
        lag = q("SELECT ts, partition, lag FROM lag WHERE grp=? AND ts>=? AND lag IS NOT NULL ORDER BY ts",
                (group, since))
        if not lag.empty:
            lag["time"] = pd.to_datetime(lag["ts"], unit="s", utc=True).dt.tz_convert(None)
            lag["partition"] = "p" + lag["partition"].astype(str)
            st.altair_chart(
                alt.Chart(lag).mark_line(strokeWidth=2)
                .encode(x=alt.X("time:T", title=None), y=alt.Y("lag:Q", title="messages behind"),
                        color=alt.Color("partition:N", scale=PART_COLORS, legend=alt.Legend(orient="top")),
                        tooltip=[alt.Tooltip("time:T", format="%H:%M:%S"), "partition:N", "lag:Q"]),
                width="stretch")

    recent = q("""SELECT datetime(event_ts,'unixepoch','localtime') AS time, wiki, title,
                         CASE bot WHEN 1 THEN 'bot' ELSE 'human' END AS who, type, consumer, partition
                  FROM edits WHERE grp=? ORDER BY consumed_ts DESC LIMIT 15""", (group,))
    st.subheader("Latest edits")
    st.dataframe(recent, hide_index=True, width="stretch")


live()
