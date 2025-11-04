import os, time, logging, requests
from datetime import datetime, timezone
from urllib.parse import urlencode
from common.kafka_client import make_producer

log = logging.getLogger("news")

def run():
    key = os.getenv("NEWSAPI_KEY")
    if not key:
        log.warning("NEWSAPI_KEY missing; news producer disabled.")
        return
    query = os.getenv("NEWS_QUERY", "Apple OR Tesla OR Nvidia")
    poll = int(os.getenv("NEWS_POLL_SECONDS", "300"))
    p = make_producer()
    seen = set()
    log.info("Starting news loop: query='%s' every %ss", query, poll)
    while True:
        try:
            params = {
                "q": query, "language": "en", "sortBy": "publishedAt",
                "pageSize": 50, "apiKey": key
            }
            r = requests.get("https://newsapi.org/v2/everything?"+urlencode(params), timeout=20)
            r.raise_for_status()
            data = r.json()
            for a in data.get("articles", []):
                uid = a.get("url")
                if not uid or uid in seen: 
                    continue
                seen.add(uid)
                msg = {
                    "ts": a.get("publishedAt"),
                    "source":"newsapi",
                    "brand_guess": None,
                    "title": a.get("title"),
                    "description": a.get("description"),
                    "url": a.get("url"),
                    "meta": {"author": a.get("author"), "source": (a.get("source") or {}).get("name")}
                }
                p.send("news.headlines.raw", msg)
                log.info("sent %s", a.get("title")[:80])
        except Exception as e:
            log.warning("news poll error: %s", e)
        time.sleep(poll)
