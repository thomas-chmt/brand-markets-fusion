import os, time, logging, praw, re
from datetime import datetime, timezone
from common.kafka_client import make_producer

log = logging.getLogger("reddit")

DEFAULT_BRANDS = {
    "AAPL": ["apple","iphone","mac","ipad","ios","aapl"],
    "TSLA": ["tesla","elon","autopilot","model 3","model y","tsla"],
    "NVDA": ["nvidia","gpu","cuda","h100","h200","nvda"],
}

def _infer_ticker(text: str):
    if not text: return None
    low = text.lower()
    for tk, kws in DEFAULT_BRANDS.items():
        if any(k in low for k in kws):
            return tk
    m = re.findall(r"\b[A-Z]{2,5}\b", text)
    for cand in m:
        if cand in DEFAULT_BRANDS:
            return cand
    return None

def run():
    cid  = os.getenv("REDDIT_CLIENT_ID")
    csec = os.getenv("REDDIT_CLIENT_SECRET")
    ua   = os.getenv("REDDIT_USER_AGENT","brand-markets-fusion/0.1 by yourname")
    if not (cid and csec):
        log.warning("Reddit creds missing; reddit producer disabled.")
        return

    subs = [s.strip() for s in os.getenv("REDDIT_SUBS","stocks,investing,wallstreetbets,technology").split(",") if s.strip()]
    poll = int(os.getenv("REDDIT_POLL_SECONDS","60"))

    # multi-subreddit query in ONE call (reduces rate-limit pressure)
    multi = "+".join(subs)

    r = praw.Reddit(client_id=cid, client_secret=csec, user_agent=ua)
    p = make_producer()
    seen = set()

    log.info("Reddit multi-sub: %s (poll=%ss)", multi, poll)
    while True:
        try:
            for post in r.subreddit(multi).new(limit=100):
                if post.id in seen: 
                    continue
                text = (post.title or "") + " " + (post.selftext or "")
                tk = _infer_ticker(text)
                if not tk:
                    continue
                msg = {
                    "ts": datetime.utcfromtimestamp(post.created_utc).replace(tzinfo=timezone.utc).isoformat(),
                    "source":"reddit",
                    "ticker": tk,
                    "title": post.title or "",
                    "text": post.selftext or "",
                    "url": f"https://reddit.com{post.permalink}",
                    "meta": {"subreddit": str(post.subreddit), "author": str(post.author)}
                }
                p.send("social.reddit.raw", msg)
                seen.add(post.id)
            time.sleep(poll)
        except Exception as e:
            log.warning("Reddit loop error: %s", e)
            time.sleep(poll)
