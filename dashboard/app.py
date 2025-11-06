# dashboard/app.py
# Requirements (dashboard/requirements.txt):
# streamlit, pandas, altair, oracledb, vaderSentiment

import os, json, re
import pandas as pd
import streamlit as st
import altair as alt
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

# ------------- ENV (container-internal DB hostnames) -------------
ORACLE = dict(
    host=os.getenv("ORACLE_HOST", "oracle"),
    port=int(os.getenv("ORACLE_PORT", "1521")),
    service=os.getenv("ORACLE_SERVICE", "XEPDB1"),
    user=os.getenv("ORACLE_USER", "APP"),
    pwd=os.getenv("ORACLE_PASSWORD", "app_pwd"),
)

LOOKBACK_MAP = {
    "30 min": 0.5, "1 hour": 1, "3 hours": 3, "6 hours": 6,
    "12 hours": 12, "24 hours": 24, "All": 9999
}
WINDOW_MIN = 5  # sentiment window

st.set_page_config(page_title="Brand-Markets Fusion", layout="wide")
st.title("Brand-Markets Fusion — Price & Sentiment")

analyzer = SentimentIntensityAnalyzer()

# ---------------------- Oracle helpers ----------------------
def _conn():
    import oracledb
    # Return LOBs as plain strings/bytes when possible
    oracledb.defaults.fetch_lobs = True
    dsn = oracledb.makedsn(ORACLE["host"], ORACLE["port"], service_name=ORACLE["service"])
    return oracledb.connect(user=ORACLE["user"], password=ORACLE["pwd"], dsn=dsn)

@st.cache_data(ttl=30, show_spinner=False)
def available_tickers(hours: float) -> list[str]:
    """Autodiscover tickers that actually have price rows in the given window."""
    try:
        con = _conn(); cur = con.cursor()
        cur.execute(
            """
            SELECT DISTINCT JSON_VALUE(json,'$.ticker') AS tk
            FROM APP.SIGNALS_RAW
            WHERE topic='market.quotes.raw'
              AND ingest_ts > SYSTIMESTAMP - NUMTODSINTERVAL(:h,'HOUR')
            ORDER BY 1
            """,
            h=float(hours)
        )
        rows = [r[0] for r in cur.fetchall() if r[0]]
        cur.close(); con.close()
        return rows or ["AAPL","TSLA","NVDA"]
    except Exception as e:
        st.warning(f"Ticker discovery failed: {e}")
        return ["AAPL","TSLA","NVDA"]

@st.cache_data(ttl=30, show_spinner=False)
def load_prices(ticker: str, hours: float) -> pd.DataFrame:
    """
    Price points for a ticker from APP.SIGNALS_RAW using JSON_VALUE (avoids CLOBs).
    """
    try:
        con = _conn(); cur = con.cursor()
        cur.execute(
            """
            SELECT
              JSON_VALUE(json,'$.ts')     AS ts,
              JSON_VALUE(json,'$.price')  AS price
            FROM APP.SIGNALS_RAW
            WHERE topic='market.quotes.raw'
              AND JSON_VALUE(json,'$.ticker') = :tk
              AND ingest_ts > SYSTIMESTAMP - NUMTODSINTERVAL(:h,'HOUR')
            ORDER BY ingest_ts ASC
            """,
            tk=ticker, h=float(hours)
        )
        rows = cur.fetchall(); cur.close(); con.close()
        if not rows:
            return pd.DataFrame(columns=["ts","price"])
        df = pd.DataFrame(rows, columns=["ts","price"])
        # normalize timestamp to pandas datetime (UTC)
        # (AV sometimes emits 'YYYY-MM-DDTHH:MM:SSZ' or 'YYYY-MM-DD HH:MM:SSZ')
        df["ts"] = pd.to_datetime(df["ts"].str.replace("T"," ", regex=False), utc=True, errors="coerce")
        df["price"] = pd.to_numeric(df["price"], errors="coerce")
        return df.dropna(subset=["ts","price"]).sort_values("ts")
    except Exception as e:
        st.error(f"Oracle price read failed: {e}")
        return pd.DataFrame(columns=["ts","price"])

@st.cache_data(ttl=30, show_spinner=False)
def load_text_signals(hours: float) -> pd.DataFrame:
    """
    News + Reddit rows for the window. Materialize CLOBs to str immediately, then parse & score.
    """
    try:
        rows = []
        with _conn() as con:
            cur = con.cursor()
            cur.arraysize = 1000
            cur.execute(
                """
                SELECT ingest_ts, topic, ts, json
                FROM APP.SIGNALS_RAW
                WHERE topic IN ('news.headlines.raw','social.reddit.raw')
                  AND ingest_ts > SYSTIMESTAMP - NUMTODSINTERVAL(:h,'HOUR')
                ORDER BY ingest_ts DESC
                """,
                h=float(hours)
            )
            for ingest_ts, topic, ts_s, j in cur:
                if hasattr(j, "read"):  # CLOB -> read now
                    j = j.read()
                rows.append((ingest_ts, topic, ts_s, j))
        if not rows:
            return pd.DataFrame(columns=["ts","ticker","topic","sentiment","title","description","text"])
        df = pd.DataFrame(rows, columns=["ingest_ts","topic","ts","json"])
        # parse json
        def parse(s):
            try: return json.loads(s) if isinstance(s, str) else {}
            except: return {}
        j = df["json"].map(parse)
        df["title"] = j.map(lambda o: o.get("title"))
        df["description"] = j.map(lambda o: o.get("description"))
        df["text"] = j.map(lambda o: o.get("text"))
        tk0 = j.map(lambda o: o.get("ticker"))
        # normalize ts
        df["ts"] = pd.to_datetime(df["ts"].str.replace("T"," ", regex=False), utc=True, errors="coerce")
        # sentiment per item
        full = (df["title"].fillna("") + " " + df["description"].fillna("") + " " + df["text"].fillna("")).str.strip()
        df["sentiment"] = full.map(lambda t: float(analyzer.polarity_scores(t)["compound"]) if t else 0.0)

        # fallback ticker inference
        def infer_tk(text: str) -> str | None:
            if not text: return None
            low = text.lower()
            for tk, kws in {
                "AAPL": ["apple","iphone","mac","ipad","ios","aapl"],
                "TSLA": ["tesla","elon","autopilot","model 3","model y","tsla"],
                "NVDA": ["nvidia","gpu","cuda","h100","h200","nvda"],
            }.items():
                if any(k in low for k in kws): return tk
            m = re.findall(r"\b[A-Z]{2,5}\b", text)
            for cand in m:
                if cand in {"AAPL","TSLA","NVDA"}:
                    return cand
            return None

        df["ticker"] = [t if t else infer_tk(txt) for t, txt in zip(tk0, full)]
        return df.dropna(subset=["ts"])
    except Exception as e:
        st.error(f"Oracle text read failed: {e}")
        return pd.DataFrame(columns=["ts","ticker","topic","sentiment","title","description","text"])

# ---------------------- UI controls ----------------------
left, right = st.sidebar.columns([1,1])
lookback_label = left.selectbox("Look back", list(LOOKBACK_MAP.keys()), index=3)
hours = LOOKBACK_MAP[lookback_label]
tickers_now = available_tickers(hours)
ticker = right.selectbox("Company (ticker)", tickers_now, index=0)

st.markdown(f"### {ticker} — last {lookback_label.lower()}  ↻")

# ---------------------- Load data ----------------------
prices = load_prices(ticker, hours)
texts_all = load_text_signals(hours)
texts = texts_all[texts_all["ticker"] == ticker].copy()

# ---- Build sentiment series on 5-minute windows
if not texts.empty:
    s_df = texts.set_index("ts").sort_index()
    sent_win = s_df["sentiment"].resample(f"{WINDOW_MIN}T").mean().reset_index()
    sent_win.rename(columns={"sentiment":"sentiment_avg"}, inplace=True)
else:
    sent_win = pd.DataFrame(columns=["ts","sentiment_avg"])

# ---- Align price to 5-minute grid for overlay
def to_5min(df):
    if df.empty: return df
    x = df.set_index("ts").sort_index().resample(f"{WINDOW_MIN}T").last()
    return x.reset_index()

price_5 = to_5min(prices)
combo = pd.merge(price_5, sent_win, on="ts", how="outer").sort_values("ts")

# ---------------------- Summary metrics ----------------------
price_points = len(prices)
news_mentions = int((texts["topic"] == "news.headlines.raw").sum()) if not texts.empty else 0
reddit_mentions = int((texts["topic"] == "social.reddit.raw").sum()) if not texts.empty else 0

m1, m2, m3 = st.columns(3)
m1.metric("Price ticks", price_points)
m2.metric("News items", news_mentions)
m3.metric("Reddit posts", reddit_mentions)

# ---------------------- Charts ----------------------
c1, c2 = st.columns(2)

with c1:
    st.subheader("Price over time")
    if prices.empty:
        st.info("No price data in this window.")
    else:
        base = alt.Chart(prices).encode(
            x=alt.X("ts:T", title="Time"),
            y=alt.Y("price:Q", title="Price")
        ).properties(height=300)
        ch_line = base.mark_line()
        ch_pts  = base.mark_circle(size=28, opacity=0.6)
        st.altair_chart(ch_line + ch_pts, use_container_width=True)

with c2:
    st.subheader(f"Sentiment (window = {WINDOW_MIN} min)")
    if sent_win.empty:
        st.info("No sentiment data in this window.")
    else:
        ch2 = alt.Chart(sent_win).mark_line().encode(
            x=alt.X("ts:T", title="Time"),
            y=alt.Y("sentiment_avg:Q", title="Sentiment (compound)"),
            tooltip=["ts:T","sentiment_avg:Q"]
        ).properties(height=300)
        st.altair_chart(ch2, use_container_width=True)

st.subheader("Log(price) vs Sentiment (dual-axis)")
if combo.empty or combo[["price","sentiment_avg"]].dropna(how="all").empty:
    st.info("Not enough overlapping data to compare.")
else:
    base = alt.Chart(combo).encode(x=alt.X("ts:T", title="Time")).properties(height=340)

    price_line = base.mark_line().encode(
        y=alt.Y("price:Q",
                title="Price (log scale)",
                scale=alt.Scale(type="log", zero=False)),
        tooltip=["ts:T","price:Q"]
    )

    sent_line = base.mark_line(color="#ff7f0e").encode(
        y=alt.Y("sentiment_avg:Q",
                title="Sentiment",
                axis=alt.Axis(titleColor="#ff7f0e", orient="right")),
        tooltip=["ts:T","sentiment_avg:Q"]
    )

    chart = alt.layer(price_line, sent_line).resolve_scale(y='independent')
    st.altair_chart(chart, use_container_width=True)

# ---------------------- All-ticker activity table (window) ----------------------
@st.cache_data(ttl=30, show_spinner=False)
def all_activity(hours: float, texts_df: pd.DataFrame) -> pd.DataFrame:
    # price counts by ticker from Oracle (fast, JSON_VALUE)
    con = _conn(); cur = con.cursor()
    cur.execute(
        """
        SELECT JSON_VALUE(json,'$.ticker') AS tk, COUNT(*)
        FROM APP.SIGNALS_RAW
        WHERE topic='market.quotes.raw'
          AND ingest_ts > SYSTIMESTAMP - NUMTODSINTERVAL(:h,'HOUR')
        GROUP BY JSON_VALUE(json,'$.ticker')
        """, h=float(hours)
    )
    price_counts = dict(cur.fetchall())
    cur.close(); con.close()

    if texts_df.empty:
        df = pd.DataFrame(columns=["ticker","price_ticks","news","reddit"])
        return df

    tmp = texts_df.copy()
    tmp["is_news"]   = tmp["topic"].eq("news.headlines.raw")
    tmp["is_reddit"] = tmp["topic"].eq("social.reddit.raw")
    agg = (tmp.groupby("ticker")
           .agg(news=("is_news","sum"), reddit=("is_reddit","sum"))
           .reset_index())
    agg["price_ticks"] = agg["ticker"].map(lambda tk: int(price_counts.get(tk, 0)))
    return agg.sort_values(["price_ticks","news","reddit"], ascending=False)

with st.expander("All tickers activity (current window)"):
    st.dataframe(all_activity(hours, texts_all), use_container_width=True)

# tiny debug footer
st.caption(f"Loaded — prices: {len(prices)} · text rows (selected): {len(texts)} · 5-min bins: {len(sent_win)}")
