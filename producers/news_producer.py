import os, time, yaml
from newsapi import NewsApiClient
from datetime import datetime, timezone
from common import make_producer, backoff

TOPIC = "news.headlines.raw"

def norm_ts(dt: datetime):
    if isinstance(dt, datetime):
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat()
    return datetime.now(timezone.utc).isoformat()

def load_brands():
    with open("/app/spark/brand_map.yaml", "r") as f:
        return yaml.safe_load(f)

def run():
    api_key = os.getenv("NEWSAPI_KEY")
    newsapi = NewsApiClient(api_key=api_key)
    producer = make_producer()
    brands = load_brands()

    q = "AAPL OR TSLA OR NVDA OR Apple OR Tesla OR Nvidia"
    retries = 0
    while True:
        try:
            data = newsapi.get_everything(q=q, language="en", sort_by="publishedAt", page_size=25)
            articles = data.get("articles", [])
            for a in articles:
                title = a.get("title") or ""
                desc = a.get("description") or ""
                text = f"{title}. {desc}"
                brand=None; ticker=None
                for b, cfg in brands.items():
                    if brand: break
                    for kw in cfg.get("keywords", []):
                        if kw.lower() in text.lower():
                            brand=b; ticker=cfg["tickers"][0]; break
                if not brand:
                    continue
                pub = a.get("publishedAt")
                if pub:
                    try:
                        pub_dt = datetime.fromisoformat(pub.replace("Z","+00:00"))
                    except Exception:
                        pub_dt = datetime.now(timezone.utc)
                else:
                    pub_dt = datetime.now(timezone.utc)
                payload = {
                    "ts": norm_ts(pub_dt),
                    "source": "news",
                    "brand": brand,
                    "ticker": ticker,
                    "title": title,
                    "text": desc,
                    "url": a.get("url"),
                    "meta": {"source": (a.get("source") or {}).get("name","")}
                }
                producer.send(TOPIC, payload)
            producer.flush()
            retries = 0
            time.sleep(60)
        except Exception as e:
            print("news_producer error:", e)
            retries += 1
            backoff(retries)
