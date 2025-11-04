import os, time, logging, praw
from common.kafka_client import make_producer
from datetime import datetime, timezone

log = logging.getLogger("reddit")

DEFAULT_BRANDS = {
    "AAPL": ["apple","iphone","mac"],
    "TSLA": ["tesla","elon"],
    "NVDA": ["nvidia","gpu","cuda"]
}

def run():
    cid = os.getenv("REDDIT_CLIENT_ID")
    csec = os.getenv("REDDIT_CLIENT_SECRET")
    ua = os.getenv("REDDIT_USER_AGENT","brand-markets-fusion/0.1 by yourname")
    if not (cid and csec):
        log.warning("Reddit creds missing; reddit producer disabled.")
        return

    subs = [s.strip() for s in os.getenv("REDDIT_SUBS","stocks").split(",") if s.strip()]
    poll = int(os.getenv("REDDIT_POLL_SECONDS","120"))

    r = praw.Reddit(client_id=cid, client_secret=csec, user_agent=ua)
    p = make_producer()
    seen = set()

    log.info("Starting reddit loop: subs=%s every %ss", subs, poll)
    while True:
        try:
            for s in subs:
                for post in r.subreddit(s).new(limit=30):
                    if post.id in seen: 
                        continue
                    text = (post.title or "") + " " + (post.selftext or "")
                    lower = text.lower()
                    matched = None
                    for ticker, kws in DEFAULT_BRANDS.items():
                        if any(k in lower for k in kws):
                            matched = ticker; break
                    if matched:
                        msg = {
                            "ts": datetime.utcfromtimestamp(post.created_utc).replace(tzinfo=timezone.utc).isoformat(),
                            "source":"reddit",
                            "ticker": matched,
                            "title": post.title,
                            "text": post.selftext or "",
                            "url": f"https://reddit.com{post.permalink}",
                            "meta": {"subreddit": s, "author": str(post.author)}
                        }
                        p.send("social.reddit.raw", msg)
                        seen.add(post.id)
                        log.info("sent %s %s", matched, msg["url"])
            time.sleep(poll)
        except Exception as e:
            log.warning("reddit loop error: %s", e)
            time.sleep(poll)
