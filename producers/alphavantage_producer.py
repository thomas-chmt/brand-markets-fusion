import os, time, requests
from datetime import datetime, timezone
from common import make_producer, backoff

TOPIC = "market.quotes.raw"

def norm_ts(s):
    try:
        dt = datetime.strptime(s, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
        return dt.isoformat()
    except Exception:
        return datetime.now(timezone.utc).isoformat()

def fetch_intraday(symbol, key, interval="1min"):
    url = "https://www.alphavantage.co/query"
    params = {"function":"TIME_SERIES_INTRADAY","symbol":symbol,"interval":interval,"apikey":key,"outputsize":"compact"}
    r = requests.get(url, params=params, timeout=20)
    r.raise_for_status()
    return r.json()

def run():
    key = os.getenv("ALPHAVANTAGE_KEY")
    producer = make_producer()
    tickers = ["AAPL","TSLA","NVDA"]
    retries = 0
    while True:
        try:
            for t in tickers:
                data = fetch_intraday(t, key, interval="1min")
                series = data.get("Time Series (1min)", {})
                for ts, row in list(series.items())[:5]:
                    payload = {
                        "ts": norm_ts(ts),
                        "ticker": t,
                        "price": float(row["4. close"]),
                        "open": float(row["1. open"]),
                        "high": float(row["2. high"]),
                        "low": float(row["3. low"]),
                        "volume": float(row["5. volume"])
                    }
                    producer.send(TOPIC, payload)
            producer.flush()
            retries = 0
            time.sleep(75)
        except Exception as e:
            print("alphavantage_producer error:", e)
            retries += 1
            backoff(retries)
