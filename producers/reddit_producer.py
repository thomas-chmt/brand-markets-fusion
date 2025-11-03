import os, time, yaml
import praw
from datetime import datetime, timezone
from common import make_producer, backoff

TOPIC = "social.reddit.raw"

def norm_ts(ts):
    if isinstance(ts, (int, float)):
        return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()
    return datetime.now(timezone.utc).isoformat()

def load_brands():
    with open("/app/spark/brand_map.yaml", "r") as f:
        return yaml.safe_load(f)

def classify_brand(text, brands):
    text_l = (text or "").lower()
    for brand, cfg in brands.items():
        for kw in cfg.get("keywords", []):
            if kw.lower() in text_l:
                return brand, cfg["tickers"][0]
    return None, None

def run():
    client_id = os.getenv("REDDIT_CLIENT_ID")
    client_secret = os.getenv("REDDIT_CLIENT_SECRET")
    user_agent = os.getenv("REDDIT_USER_AGENT", "bmf/0.1")
    subreddits = ["stocks", "investing", "technology"]
    query = "AAPL OR TSLA OR NVDA OR Apple OR Tesla OR Nvidia"

    reddit = praw.Reddit(client_id=client_id, client_secret=client_secret, user_agent=user_agent)
    producer = make_producer()
    brands = load_brands()

    retries = 0
    while True:
        try:
            for sub in subreddits:
                for post in reddit.subreddit(sub).search(query=query, sort="new", limit=10):
                    title = post.title or ""
                    body = post.selftext or ""
                    brand, ticker = classify_brand(title + " " + body, brands)
                    if not brand:
                        continue
                    payload = {
                        "ts": norm_ts(post.created_utc),
                        "source": "reddit",
                        "brand": brand,
                        "ticker": ticker,
                        "title": title,
                        "text": body,
                        "url": f"https://www.reddit.com{post.permalink}",
                        "meta": {"subreddit": sub, "score": int(post.score)}
                    }
                    producer.send(TOPIC, payload)
            producer.flush()
            retries = 0
            time.sleep(30)
        except Exception as e:
            print("reddit_producer error:", e)
            retries += 1
            backoff(retries)
