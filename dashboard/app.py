# dashboard/app.py
# Requirements (dashboard/requirements.txt):
# streamlit, pandas, altair, oracledb, vaderSentiment

import os, json, re
import pandas as pd
import streamlit as st
import altair as alt
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

# ---------------------- config ----------------------
LOCAL_TZ = ZoneInfo(os.getenv("LOCAL_TZ", "Europe/Paris"))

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
    "12 hours": 12, "24 hours": 24
}
WINDOW_MIN = 5  # sentiment window

st.set_page_config(page_title="Brand-Markets Fusion", layout="wide")
st.title("Brand-Markets Fusion — Price & Sentiment")

analyzer = SentimentIntensityAnalyzer()

# ---------------------- helpers ----------------------
def _y_domain(series: pd.Series, pad_frac: float = 0.05, clamp_low: float | None = None) -> list[float] | None:
    if series is None or series.empty:
        return None
    lo = float(series.min()); hi = float(series.max())
    if not pd.notna(lo) or not pd.notna(hi):
        return None
    rng = hi - lo
    pad = rng * pad_frac if rng > 0 else max(1e-6, abs(lo) * 5e-4)
    low = max(clamp_low, lo - pad) if clamp_low is not None else lo - pad
    high = hi + pad
    if high <= low:
        high = low * (1 + 1e-6)
    return [low, high]

def _day_bounds_local_to_utc(day) -> tuple[pd.Timestamp, pd.Timestamp]:
    """Given a date (naive), return [start_utc, end_utc) for that day in LOCAL_TZ."""
    start_local = pd.Timestamp(pd.to_datetime(day), tz=LOCAL_TZ).floor("D")
    end_local = start_local + pd.Timedelta(days=1)
    return start_local.tz_convert("UTC"), end_local.tz_convert("UTC")

def _parse_ts_to_utc(series: pd.Series) -> pd.Series:
    """Robust UTC parser for '2025-11-07T19:59:00Z', '2025-11-07 19:59:00Z', or with '+00:00'."""
    if series is None or series.empty:
        return pd.to_datetime([], utc=True)
    s = series.astype(str).str.replace("T", " ", regex=False)
    s = s.str.replace("Z", "+00:00", regex=False)
    return pd.to_datetime(s, utc=True, errors="coerce")

# ---------------------- Oracle helpers ----------------------
# SQL snippet to parse event ts robustly INSIDE Oracle
TS_PARSE_SQL = """
TO_TIMESTAMP_TZ(
  REGEXP_REPLACE(
    REGEXP_REPLACE(JSON_VALUE(json,'$.ts'), 'T', ' '),
    'Z$', ' +00:00'
  ),
  'YYYY-MM-DD HH24:MI:SS TZH:TZM'
)
"""

def _conn():
    import oracledb
    oracledb.defaults.fetch_lobs = True  # Return LOBs as plain strings/bytes when possible
    dsn = oracledb.makedsn(ORACLE["host"], ORACLE["port"], service_name=ORACLE["service"])
    return oracledb.connect(user=ORACLE["user"], password=ORACLE["pwd"], dsn=dsn)

@st.cache_data(ttl=30, show_spinner=False)
def available_tickers(hours: float) -> list[str]:
    """Autodiscover tickers that actually have price rows in the given window (hours) by ingest time."""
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
def available_tickers_day(start_utc: pd.Timestamp, end_utc: pd.Timestamp) -> list[str]:
    """Tickers that have price rows between start_utc and end_utc (UTC timestamps) by EVENT time."""
    try:
        con = _conn(); cur = con.cursor()
        cur.execute(
            f"""
            SELECT DISTINCT JSON_VALUE(json,'$.ticker') AS tk
            FROM APP.SIGNALS_RAW
            WHERE topic='market.quotes.raw'
              AND {TS_PARSE_SQL} >= :start_ts AND {TS_PARSE_SQL} < :end_ts
            ORDER BY 1
            """,
            start_ts=start_utc.to_pydatetime(), end_ts=end_utc.to_pydatetime()
        )
        rows = [r[0] for r in cur.fetchall() if r[0]]
        cur.close(); con.close()
        return rows or ["AAPL","TSLA","NVDA"]
    except Exception as e:
        st.warning(f"Ticker discovery (day) failed: {e}")
        return ["AAPL","TSLA","NVDA"]

@st.cache_data(ttl=30, show_spinner=False)
def load_prices(ticker: str, hours: float) -> pd.DataFrame:
    """Window mode: price points (ingest-time filtered)."""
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
        df["ts"] = _parse_ts_to_utc(df["ts"])
        df["price"] = pd.to_numeric(df["price"], errors="coerce")
        return df.dropna(subset=["ts","price"]).sort_values("ts")
    except Exception as e:
        st.error(f"Oracle price read failed: {e}")
        return pd.DataFrame(columns=["ts","price"])

@st.cache_data(ttl=30, show_spinner=False)
def load_prices_range(ticker: str, start_utc: pd.Timestamp, end_utc: pd.Timestamp) -> pd.DataFrame:
    """Day mode: prices for ticker between [start_utc, end_utc) by EVENT time."""
    try:
        con = _conn(); cur = con.cursor()
        cur.execute(
            f"""
            SELECT
              JSON_VALUE(json,'$.ts')     AS ts,
              JSON_VALUE(json,'$.price')  AS price
            FROM APP.SIGNALS_RAW
            WHERE topic='market.quotes.raw'
              AND JSON_VALUE(json,'$.ticker') = :tk
              AND {TS_PARSE_SQL} >= :start_ts AND {TS_PARSE_SQL} < :end_ts
            ORDER BY {TS_PARSE_SQL} ASC
            """,
            tk=ticker, start_ts=start_utc.to_pydatetime(), end_ts=end_utc.to_pydatetime()
        )
        rows = cur.fetchall(); cur.close(); con.close()
        if not rows:
            return pd.DataFrame(columns=["ts","price"])
        df = pd.DataFrame(rows, columns=["ts","price"])
        df["ts"] = _parse_ts_to_utc(df["ts"])
        df["price"] = pd.to_numeric(df["price"], errors="coerce")
        return df.dropna(subset=["ts","price"]).sort_values("ts")
    except Exception as e:
        st.error(f"Oracle price (day) read failed: {e}")
        return pd.DataFrame(columns=["ts","price"])

@st.cache_data(ttl=30, show_spinner=False)
def load_text_signals(hours: float) -> pd.DataFrame:
    """Window mode: News + Reddit rows (ingest-time filtered)."""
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
                if hasattr(j, "read"):
                    j = j.read()
                rows.append((ingest_ts, topic, ts_s, j))
        return _parse_text_rows(rows)
    except Exception as e:
        st.error(f"Oracle text read failed: {e}")
        return pd.DataFrame(columns=["ts","ticker","topic","sentiment","title","description","text","url","meta_source","meta_subreddit"])

@st.cache_data(ttl=30, show_spinner=False)
def load_text_signals_range(start_utc: pd.Timestamp, end_utc: pd.Timestamp) -> pd.DataFrame:
    """Day mode: News + Reddit rows by EVENT time."""
    try:
        rows = []
        with _conn() as con:
            cur = con.cursor()
            cur.arraysize = 1000
            cur.execute(
                f"""
                SELECT {TS_PARSE_SQL} AS event_ts, topic, JSON_VALUE(json,'$.ts') AS ts_raw, json
                FROM APP.SIGNALS_RAW
                WHERE topic IN ('news.headlines.raw','social.reddit.raw')
                  AND {TS_PARSE_SQL} >= :start_ts AND {TS_PARSE_SQL} < :end_ts
                ORDER BY {TS_PARSE_SQL} DESC
                """,
                start_ts=start_utc.to_pydatetime(), end_ts=end_utc.to_pydatetime()
            )
            for event_ts, topic, ts_s, j in cur:
                if hasattr(j, "read"):
                    j = j.read()
                # we still pass through original JSON ts string for parsing consistency
                rows.append((event_ts, topic, ts_s, j))
        # remap columns to match _parse_text_rows expectations (ingest_ts not used here)
        rows2 = []
        for event_ts, topic, ts_s, j in rows:
            rows2.append((event_ts, topic, ts_s, j))  # use event_ts in ingest_ts slot just to carry through
        return _parse_text_rows(rows2)
    except Exception as e:
        st.error(f"Oracle text (day) read failed: {e}")
        return pd.DataFrame(columns=["ts","ticker","topic","sentiment","title","description","text","url","meta_source","meta_subreddit"])

def _parse_text_rows(rows: list[tuple]) -> pd.DataFrame:
    if not rows:
        return pd.DataFrame(columns=[
            "ts","ticker","topic","sentiment","title","description","text","url","meta_source","meta_subreddit"
        ])
    df = pd.DataFrame(rows, columns=["ingest_ts","topic","ts","json"])

    def parse(s):
        try: return json.loads(s) if isinstance(s, str) else {}
        except: return {}

    j = df["json"].map(parse)
    df["title"] = j.map(lambda o: o.get("title"))
    df["description"] = j.map(lambda o: o.get("description"))
    df["text"] = j.map(lambda o: o.get("text"))
    df["url"] = j.map(lambda o: o.get("url"))
    # news items (if produced) may carry meta.source; reddit carries meta.subreddit
    df["meta_source"] = j.map(lambda o: (o.get("meta") or {}).get("source"))
    df["meta_subreddit"] = j.map(lambda o: (o.get("meta") or {}).get("subreddit"))
    tk0 = j.map(lambda o: o.get("ticker"))

    # normalize event ts to UTC
    df["ts"] = _parse_ts_to_utc(df["ts"])

    # sentiment
    full = (df["title"].fillna("") + " " + df["description"].fillna("") + " " + df["text"].fillna("")).str.strip()
    df["sentiment"] = full.map(lambda t: float(analyzer.polarity_scores(t)["compound"]) if t else 0.0)

    # ticker inference
    CASHTAG = re.compile(r'(?<![A-Za-z0-9_])\$(AAPL|TSLA|NVDA)\b', re.IGNORECASE)
    BARE    = re.compile(r'\b(AAPL|TSLA|NVDA)\b', re.IGNORECASE)
    def infer_tk(text: str) -> str | None:
        if not text: return None
        low = text.lower()
        for tk, kws in {
            "AAPL": ["apple","iphone","mac","ipad","ios","aapl"],
            "TSLA": ["tesla","elon","autopilot","model 3","model y","tsla"],
            "NVDA": ["nvidia","gpu","cuda","h100","h200","nvda"],
        }.items():
            if any(k in low for k in kws): return tk
        m = CASHTAG.search(text)
        if m: return m.group(1).upper()
        m = BARE.search(text)
        if m: return m.group(1).upper()
        return None

    df["ticker"] = [t if t else infer_tk(txt) for t, txt in zip(tk0, full)]
    return df.dropna(subset=["ts"])

# ---------------------- UI controls ----------------------
left, right = st.sidebar.columns([1, 1])

mode = st.sidebar.radio("Time mode", ["Window", "Day"], index=0, horizontal=True)

if mode == "Day":
    today_local = pd.Timestamp.now(tz=LOCAL_TZ).date()
    day = st.sidebar.date_input("Day (local)", value=today_local)
    start_utc, end_utc = _day_bounds_local_to_utc(day)
    # discover tickers that actually have prices on that day (by event time)
    tickers_now = available_tickers_day(start_utc, end_utc)
    ticker = right.selectbox("Company (ticker)", tickers_now, index=0)
    st.markdown(f"### {ticker} — {pd.to_datetime(day).strftime('%Y-%m-%d')} ({LOCAL_TZ.key})  ↻")
else:
    lookback_label = left.selectbox("Look back", list(LOOKBACK_MAP.keys()), index=3)
    hours = LOOKBACK_MAP[str(lookback_label)]
    tickers_now = available_tickers(hours)
    ticker = right.selectbox("Company (ticker)", tickers_now, index=0)
    st.markdown(f"### {ticker} — last {str(lookback_label).lower()}  ↻")

# ---------------------- Load data ----------------------
if mode == "Day":
    prices = load_prices_range(ticker, start_utc, end_utc)
    texts_all = load_text_signals_range(start_utc, end_utc)
else:
    prices = load_prices(ticker, hours)
    texts_all = load_text_signals(hours)

texts = texts_all[texts_all["ticker"] == ticker].copy()

# ---- Build sentiment series on 5-minute windows
if not texts.empty:
    s_df = texts.set_index("ts").sort_index()
    sent_win = s_df["sentiment"].resample(f"{WINDOW_MIN}T").mean().reset_index()
    sent_win.rename(columns={"sentiment": "sentiment_avg"}, inplace=True)
else:
    sent_win = pd.DataFrame(columns=["ts", "sentiment_avg"])

# ---- Align price to 5-minute grid for overlay
def to_5min(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame(columns=["ts", "price"])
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
        st.info("No price data in this selection.")
    else:
        dom_lin = _y_domain(prices["price"])
        base = alt.Chart(prices).encode(
            x=alt.X("ts:T", title="Time"),
            y=alt.Y(
                "price:Q",
                title="Price",
                scale=alt.Scale(domain=dom_lin, zero=False, nice=False) if dom_lin else alt.Undefined
            ),
            tooltip=[alt.Tooltip("ts:T", title="Time"), alt.Tooltip("price:Q", title="Price", format=".4f")]
        ).properties(height=300)
        st.altair_chart(base.mark_line() + base.mark_circle(size=28, opacity=0.6), use_container_width=True)

with c2:
    st.subheader(f"Sentiment (window = {WINDOW_MIN} min)")
    if sent_win.empty:
        st.info("No sentiment data in this selection.")
    else:
        ch2 = alt.Chart(sent_win).mark_line().encode(
            x=alt.X("ts:T", title="Time"),
            y=alt.Y("sentiment_avg:Q", title="Sentiment (compound)", scale=alt.Scale(domain=[-1, 1])),
            tooltip=["ts:T","sentiment_avg:Q"]
        ).properties(height=300)
        st.altair_chart(ch2, use_container_width=True)

st.subheader("Log(price) vs Sentiment (dual-axis)")
if combo.empty or combo[["price","sentiment_avg"]].dropna(how="all").empty:
    st.info("Not enough overlapping data to compare.")
else:
    dom_log = _y_domain(combo["price"].dropna(), clamp_low=1e-6)
    base = alt.Chart(combo).encode(x=alt.X("ts:T", title="Time")).properties(height=340)

    price_line = base.mark_line().encode(
        y=alt.Y(
            "price:Q",
            title="Price (log scale)",
            scale=alt.Scale(type="log", zero=False, nice=False, domain=dom_log) if dom_log else alt.Scale(type="log", zero=False, nice=False)
        ),
        tooltip=["ts:T","price:Q"]
    )

    sent_line = base.mark_line(color="#ff7f0e").encode(
        y=alt.Y(
            "sentiment_avg:Q",
            title="Sentiment",
            axis=alt.Axis(titleColor="#ff7f0e", orient="right"),
            scale=alt.Scale(domain=[-1, 1])
        ),
        tooltip=["ts:T","sentiment_avg:Q"]
    )

    chart = alt.layer(price_line, sent_line).resolve_scale(y='independent')
    st.altair_chart(chart, use_container_width=True)

# ---------------------- All-ticker activity ----------------------
if mode != "Day":
    @st.cache_data(ttl=30, show_spinner=False)
    def all_activity(hours: float, texts_df: pd.DataFrame) -> pd.DataFrame:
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
            return pd.DataFrame(columns=["ticker","price_ticks","news","reddit"])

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
else:
    with st.expander(f"{ticker} activity for this day"):
        tmp = texts_all[texts_all["ticker"] == ticker] if not texts_all.empty else pd.DataFrame()
        news_mentions = int((tmp["topic"] == "news.headlines.raw").sum()) if not tmp.empty else 0
        reddit_mentions = int((tmp["topic"] == "social.reddit.raw").sum()) if not tmp.empty else 0
        st.dataframe(
            pd.DataFrame([{
                "ticker": ticker,
                "price_ticks": len(prices),
                "news": news_mentions,
                "reddit": reddit_mentions
            }]),
            use_container_width=True
        )

# tiny debug footer
if mode == "Day":
    st.caption(f"Loaded — mode: Day · {ticker} · {start_utc.strftime('%Y-%m-%d %H:%M')}Z → {end_utc.strftime('%Y-%m-%d %H:%M')}Z · prices: {len(prices)} · text rows (selected): {len(texts)} · 5-min bins: {len(sent_win)}")
else:
    st.caption(f"Loaded — mode: Window · {ticker} · lookback: {lookback_label} · prices: {len(prices)} · text rows (selected): {len(texts)} · 5-min bins: {len(sent_win)}")

# ---------------------- Latest snapshots (last Reddit, News, Market) ----------------------
st.markdown("### Latest snapshots")

def _fmt_when(ts_utc: pd.Timestamp) -> str:
    if pd.isna(ts_utc): return "—"
    ts_local = pd.to_datetime(ts_utc).tz_convert(LOCAL_TZ)
    delta = pd.Timestamp.now(tz=LOCAL_TZ) - ts_local
    mins = int(delta.total_seconds() // 60)
    if mins < 1:
        rel = "just now"
    elif mins < 60:
        rel = f"{mins} min ago"
    else:
        hrs = mins // 60
        rel = f"{hrs} h ago"
    return f"{ts_local.strftime('%Y-%m-%d %H:%M:%S %Z')}  ·  {rel}"

# pick latest rows for the selected ticker
last_news = None
last_reddit = None
if not texts.empty:
    _n = texts[texts["topic"] == "news.headlines.raw"].sort_values("ts")
    _r = texts[texts["topic"] == "social.reddit.raw"].sort_values("ts")
    last_news = _n.iloc[-1] if len(_n) else None
    last_reddit = _r.iloc[-1] if len(_r) else None

last_quote = prices.sort_values("ts").iloc[-1] if not prices.empty else None

c_news, c_reddit, c_quote = st.columns(3)

with c_news:
    st.subheader("Latest News")
    if last_news is None:
        st.info("No news in selection.")
    else:
        title = (last_news.get("title") or "").strip() or "(no title)"
        src = last_news.get("meta_source") or "newsapi"
        when = _fmt_when(last_news["ts"])
        desc = (last_news.get("description") or "").strip()
        url = last_news.get("url")
        st.markdown(f"**{title}**")
        st.caption(f"{src} · {when}")
        if desc:
            st.write(desc if len(desc) < 400 else desc[:400] + "…")
        if url:
            st.markdown(f"[Open article]({url})")

with c_reddit:
    st.subheader("Latest Reddit")
    if last_reddit is None:
        st.info("No reddit posts in selection.")
    else:
        title = (last_reddit.get("title") or "").strip() or "(no title)"
        sub = last_reddit.get("meta_subreddit") or "reddit"
        when = _fmt_when(last_reddit["ts"])
        body = (last_reddit.get("text") or "").strip()
        url = last_reddit.get("url")
        st.markdown(f"**{title}**")
        st.caption(f"r/{sub} · {when}")
        if body:
            st.write(body if len(body) < 400 else body[:400] + "…")
        if url:
            st.markdown(f"[Open thread]({url})")

with c_quote:
    st.subheader("Latest Market Quote")
    if last_quote is None:
        st.info("No price ticks in selection.")
    else:
        tsq = last_quote["ts"]
        when = _fmt_when(tsq)
        px = float(last_quote["price"])
        st.metric(label=f"{ticker} price", value=f"{px:.4f}")
        st.caption(when)
