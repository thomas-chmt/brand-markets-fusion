import os, time, logging, praw, re
from datetime import datetime, timezone
from urllib.parse import urlparse
from common.kafka_client import make_producer

log = logging.getLogger("reddit")

# ----------------------- brand keywords -----------------------
DEFAULT_BRANDS = {
    "AAPL": ["apple", "iphone", "mac", "macbook", "ipad", "watchos", "ios", "vision pro", "aapl"],
    "TSLA": ["tesla", "elon", "autopilot", "fsd", "model 3", "model y", "cybertruck", "tsla"],
    "NVDA": ["nvidia", "geforce", "cuda", "rtx", "h100", "h200", "blackwell", "nvlink", "nvda"],
}

# Regexes from the ticker set
_TICKERS = list(DEFAULT_BRANDS.keys())                     # ["AAPL","TSLA","NVDA"]
_T_ALT = "|".join(map(re.escape, _TICKERS))
CASHTAG_RE = re.compile(rf'(?<![A-Za-z0-9_])\$(?P<tk>{_T_ALT})\b', re.IGNORECASE)
BARE_RE    = re.compile(rf'\b(?P<tk>{_T_ALT})\b', re.IGNORECASE)

# Subreddit -> ticker mapping (strong signal)
SUB_TO_TICKER = {
    "apple": "AAPL",
    "teslamotors": "TSLA",
    "nvidia": "NVDA",
}

# Domain hints (medium signal)
DOMAIN_HINTS = {
    "macrumors.com": "AAPL",
    "9to5mac.com": "AAPL",
    "theverge.com": "AAPL",  # mixed, but often relevant to Apple posts in r/apple
    "teslarati.com": "TSLA",
    "electrek.co": "TSLA",
    "nvidia.com": "NVDA",
    "videocardz.com": "NVDA",
    "techpowerup.com": "NVDA",
}

SEND_UNMATCHED = os.getenv("REDDIT_SEND_UNMATCHED", "false").lower() == "true"


# ----------------------- inference helpers -----------------------
def _infer_from_text(title: str, body: str | None) -> str | None:
    text = f"{title or ''} {body or ''}"
    low = text.lower()

    # brand keywords first (broadest coverage)
    for tk, kws in DEFAULT_BRANDS.items():
        if any(k in low for k in kws):
            return tk

    # cashtags
    m = CASHTAG_RE.search(text)
    if m:
        return m.group("tk").upper()

    # bare tickers
    m = BARE_RE.search(text)
    if m:
        return m.group("tk").upper()

    return None


def _infer_ticker(subreddit: str | None, title: str, body: str | None, url: str | None) -> str | None:
    # 1) subreddit mapping
    if subreddit:
        tk = SUB_TO_TICKER.get(str(subreddit).lower())
        if tk:
            return tk

    # 2) domain hints from outbound url
    if url:
        try:
            host = urlparse(url).netloc.lower()
            for dom, tk2 in DOMAIN_HINTS.items():
                if host.endswith(dom):
                    return tk2
        except Exception:
            pass

    # 3) final fallback: text-based inference
    return _infer_from_text(title, body)


def _iso_utc(ts: float | None) -> str | None:
    if ts is None:
        return None
    return datetime.fromtimestamp(float(ts), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# ----------------------- main loop -----------------------
def run():
    cid  = os.getenv("REDDIT_CLIENT_ID")
    csec = os.getenv("REDDIT_CLIENT_SECRET")
    ua   = os.getenv("REDDIT_USER_AGENT", "brand-markets-fusion/0.1 by yourname")
    if not (cid and csec):
        log.warning("Reddit creds missing; reddit producer disabled.")
        return

    # Include topical subs by default
    subs = [s.strip() for s in os.getenv(
        "REDDIT_SUBS",
        "stocks,investing,wallstreetbets,StockMarket,apple,teslamotors,nvidia,technology"
    ).split(",") if s.strip()]
    poll = int(os.getenv("REDDIT_POLL_SECONDS", "60"))
    limit = int(os.getenv("REDDIT_LIMIT", "100"))

    multi = "+".join(subs)

    r = praw.Reddit(client_id=cid, client_secret=csec, user_agent=ua)
    p = make_producer()
    seen = set()

    log.info(
        "Reddit multi-sub: %s (poll=%ss, limit=%s) — send_unmatched=%s",
        multi, poll, limit, SEND_UNMATCHED
    )

    while True:
        try:
            scanned = matched = 0
            sample_reject = None

            for post in r.subreddit(multi).new(limit=limit):
                pid = getattr(post, "id", None)
                if pid and pid in seen:
                    continue

                scanned += 1
                title = getattr(post, "title", "") or ""
                body  = getattr(post, "selftext", "") or ""
                url   = getattr(post, "url", None)
                sub   = getattr(getattr(post, "subreddit", None), "display_name", None)
                auth  = getattr(getattr(post, "author", None), "name", None)
                ts    = getattr(post, "created_utc", None)

                tk = _infer_ticker(sub, title, body, url)

                if not tk and not SEND_UNMATCHED:
                    if sample_reject is None:
                        sample_reject = {"sub": str(sub or ""), "title": title[:120], "url": url or ""}
                    continue

                msg = {
                    "ts": _iso_utc(ts),
                    "source": "reddit",
                    "ticker": tk,  # may be None if SEND_UNMATCHED=true
                    "title": title,
                    "text": body,
                    "url": f"https://reddit.com{getattr(post, 'permalink', '')}",
                    "meta": {"subreddit": str(sub or ""), "author": str(auth or "")},
                }

                p.send("social.reddit.raw", msg)
                if pid:
                    seen.add(pid)
                if tk:
                    matched += 1

            log.info("Reddit scan: scanned=%s matched=%s subs=%s", scanned, matched, multi)
            if matched == 0 and sample_reject:
                log.info("Reddit sample reject: %s", sample_reject)

            time.sleep(poll)
        except Exception as e:
            log.warning("Reddit loop error: %s", e)
            time.sleep(poll)
