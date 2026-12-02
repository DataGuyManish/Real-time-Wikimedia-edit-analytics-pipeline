import os

import altair as alt
import pandas as pd
import psycopg2
import streamlit as st


def query(sql):
    conn = psycopg2.connect(os.environ["PG_DSN"])
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            return pd.DataFrame(cur.fetchall(), columns=[d[0] for d in cur.description])
    finally:
        conn.close()


st.title("Wikimedia edit analytics")
st.caption("Data updates when the Airflow job runs. All times are UTC.")

daily = query("SELECT * FROM daily_wiki_summary "
              "WHERE event_date = (SELECT max(event_date) FROM daily_wiki_summary)")
if daily.empty:
    st.info("No data yet. Run the wiki_daily DAG in Airflow.")
    st.stop()

st.subheader(f"Latest day: {daily.event_date.iloc[0]} (may be a partial day)")
edits, bots = int(daily.edits.sum()), int(daily.bot_edits.sum())
a, b, c = st.columns(3)
a.metric("Edits and new pages", f"{edits:,}")
b.metric("Bot share", f"{bots / edits:.1%}")
c.metric("Active wikis", len(daily))

st.subheader("Top 10 wikis by edits")
top = daily.nlargest(10, "edits").assign(human=lambda d: d.edits - d.bot_edits)
top = top.rename(columns={"bot_edits": "bot"}).melt(
    id_vars="wiki", value_vars=["human", "bot"], var_name="who", value_name="count")
st.altair_chart(
    alt.Chart(top).mark_bar().encode(
        x=alt.X("count:Q", title="Edits"),
        y=alt.Y("wiki:N", sort="-x", title=None),
        color=alt.Color("who:N", title=None),
        tooltip=["wiki", "who", "count"],
    ),
    width="stretch",
)

# AT TIME ZONE 'UTC' makes the timestamps plain UTC, so the browser does not shift them.
minute = query("SELECT minute_start AT TIME ZONE 'UTC' AS minute_start, "
               "CASE WHEN is_bot THEN 'bot' ELSE 'human' END AS who, "
               "sum(edits)::bigint AS edits FROM edits_per_minute GROUP BY 1, 2 ORDER BY 1")
if not minute.empty:
    st.subheader("Edits per minute (UTC)")
    st.line_chart(minute.pivot(index="minute_start", columns="who", values="edits"))
