import os, time, logging, requests
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
from common.kafka_client import make_producer

log = logging.getLogger("alphavantage")

AV_URL = "https://www.alphavantage.co/query"

DEFAULT_AV_TZ = ZoneInfo("America/New_York") #fallback (never been useful yet)

def _av_timezone(meta: dict) -> ZoneInfo:
    tz_name = (meta or {}).get("6. Time Zone", "") or ""
    tz_name = tz_name.strip()
    if tz_name in ("US/Eastern", "America/New_York"):
        return ZoneInfo("America/New_York")
    return DEFAULT_AV_TZ

def _fetch_series(sym: str, key: str):
    params = dict(
        function="TIME_SERIES_INTRADAY",
        symbol=sym,
        interval="1min",
        apikey=key,
        outputsize="compact",
    )
    r = requests.get(AV_URL, params=params, timeout=25)
    r.raise_for_status()
    d = r.json()
    series = d.get("Time Series (1min)")
    if not series:
        msg = d.get("Note") or d.get("Information") or str(d)[:180]
        raise RuntimeError(f"AV empty for {sym}: {msg}")
    tz_local = _av_timezone(d.get("Meta Data", {}))

    items = []
    for ts_local_str, row in series.items():
        try:
            dt_local = datetime.strptime(ts_local_str, "%Y-%m-%d %H:%M:%S").replace(tzinfo=tz_local)
            ts_utc = dt_local.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
            px = float(row["4. close"])
            items.append((ts_utc, px))
        except Exception as e:
            log.warning("Skipping malformed bar for %s at %s: %s", sym, ts_local_str, e)

    # newest first
    items.sort(reverse=True)
    return items

def run():
    key = os.getenv("ALPHAVANTAGE_KEY")
    if not key:
        log.warning("ALPHAVANTAGE_KEY missing; market producer disabled.")
        return

    tickers = [t.strip() for t in os.getenv("MARKET_TICKERS", "AAPL,TSLA,NVDA").split(",") if t.strip()]

    # Global budget: ~100/day (free tiers is suppose to be limmited to 25 in practice we can do more)
    daily_budget = int(os.getenv("AV_DAILY_BUDGET", "95"))

    secs_per_call = max(900, int(86400 / max(1, daily_budget)))  # ~15 min default
    last_seen = {sym: None for sym in tickers}

    p = make_producer()
    idx = 0
    log.info(
        "AlphaVantage scheduler: %s tickers, budget=%s/day (~%ss between calls)",
        len(tickers), daily_budget, secs_per_call
    )

    while True:
        sym = tickers[idx % len(tickers)]
        idx += 1
        try:
            items = _fetch_series(sym, key)
            # only unseen
            cutoff = last_seen.get(sym)
            to_send = []
            for ts, px in items:
                if cutoff and ts <= cutoff:
                    break
                to_send.append((ts, px))
            if to_send:
                to_send.reverse()
                for ts, px in to_send:
                    msg = {"ts": ts, "ticker": sym, "price": float(px), "source": "alphavantage"}
                    p.send("market.quotes.raw", msg)
                last_seen[sym] = to_send[-1][0]
                log.info("AV sent %s new bars for %s (latest=%s)", len(to_send), sym, last_seen[sym])
            else:
                log.info("AV no new bars for %s (latest=%s)", sym, cutoff)
        except Exception as e:

            log.warning("AV fetch error for %s: %s", sym, e)

        time.sleep(secs_per_call)
