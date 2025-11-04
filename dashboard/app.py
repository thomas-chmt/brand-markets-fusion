# dashboard/app.py — Kafka-only mode (no Oracle)
import os, json, time
import streamlit as st
import pandas as pd

BROKERS = os.getenv("KAFKA_BROKERS", "kafka:9092")
TOPICS  = ["news.headlines.raw", "market.quotes.raw", "social.reddit.raw"]

st.set_page_config(page_title="Brand-Markets Fusion — Dashboard", layout="wide")
st.title("Brand-Markets Fusion — Dashboard")

# ---- status header ----
c1, c2 = st.columns([2,3])
with c1:
    st.subheader("Kafka status")
    st.code(f"Brokers: {BROKERS}", language="bash")

def fetch_latest(max_seconds=3, max_messages=200):
    """Poll Kafka briefly and return a dataframe of messages from both topics."""
    try:
        from kafka import KafkaConsumer
        consumer = KafkaConsumer(
            bootstrap_servers=BROKERS.split(","),
            group_id="dashboard.ui",
            auto_offset_reset="latest",
            enable_auto_commit=False,
            value_deserializer=lambda b: json.loads(b.decode("utf-8")),
            consumer_timeout_ms=int(max_seconds * 1000),
        )
    except Exception as e:
        st.error(f"Could not create Kafka consumer: {e}")
        return pd.DataFrame()

    try:
        consumer.subscribe(TOPICS)
        rows = []
        start = time.time()
        while len(rows) < max_messages and (time.time() - start) < max_seconds:
            for msg in consumer.poll(timeout_ms=250).values():
                for rec in msg:
                    val = rec.value if isinstance(rec.value, dict) else {"raw": rec.value}
                    val["_topic"] = rec.topic
                    val["_partition"] = rec.partition
                    val["_offset"] = rec.offset
                    rows.append(val)
        return pd.DataFrame(rows)
    finally:
        try:
            consumer.close()
        except Exception:
            pass

colA, colB = st.columns([1,4])
with colA:
    do_refresh = st.button("Refresh", help="Fetch a short burst of latest Kafka messages")

if do_refresh:
    st.cache_data.clear()

@st.cache_data(ttl=15)
def _cached_fetch():
    return fetch_latest(max_seconds=4, max_messages=300)

df = _cached_fetch() if not do_refresh else fetch_latest(max_seconds=4, max_messages=300)

if df.empty:
    st.warning("No fresh Kafka messages in the last few seconds. Producers may be idle; click Refresh again shortly.")
else:
    st.success(f"Fetched {len(df)} messages from Kafka.")
    with st.expander("Summary by topic", expanded=True):
        st.dataframe(df["_topic"].value_counts().rename("count").to_frame())
    st.dataframe(df, use_container_width=True)
