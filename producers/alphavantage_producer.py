import os, time, logging, requests
from datetime import datetime, timezone
from common.kafka_client import make_producer

log = logging.getLogger("alphavantage")

def _fetch_quote(sym, key):
    url = ("https://www.alphavantage.co/query?function=TIME_SERIES_INTRADAY"
           f"&symbol={sym}&interval=1min&apikey={key}")
    r = requests.get(url, timeout=20); r.raise_for_status()
    d = r.json()
    series = d.get("Time Series (1min)")
    if not series:
        note = d.get("Note") or d.get("Information") or str(d)[:200]
        raise RuntimeError(f"No series for {sym}. Hint: rate-limit? {note}")
    ts = sorted(series.keys())[-1]
    px = float(series[ts]["4. close"])
    return {
        "ts": ts + "Z",
        "ticker": sym,
        "price": px,
        "source": "alphavantage"
    }

def run():
    key = os.getenv("ALPHAVANTAGE_KEY")
    if not key:
        log.warning("ALPHAVANTAGE_KEY missing; market producer disabled.")
        return
    tickers = [t.strip() for t in os.getenv("MARKET_TICKERS","AAPL").split(",") if t.strip()]
    interval = int(os.getenv("MARKET_INTERVAL_SECONDS", "90"))
    p = make_producer()
    log.info("Starting market loop: %s every %ss", tickers, interval)
    while True:
        for sym in tickers:
            try:
                msg = _fetch_quote(sym, key)
                p.send("market.quotes.raw", msg)
                log.info("sent %s %s %s", sym, msg["ts"], msg["price"])
            except Exception as e:
                log.warning("fetch/send error for %s: %s", sym, e)
            time.sleep(interval)
