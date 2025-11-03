# /app/producers/runner.py
import os, time, threading, traceback
from news_producer import run as run_news
from alphavantage_producer import run as run_quotes

# Optional: import Reddit only if enabled
RUN_REDDIT = os.getenv("RUN_REDDIT", "false").lower() in {"1","true","yes","on"}
if RUN_REDDIT:
    from reddit_producer import run as run_reddit

def wrap(name, fn):
    def inner():
        print(f"[runner] starting {name}", flush=True)
        try:
            fn()
            print(f"[runner] {name} returned (ended)", flush=True)
        except Exception as e:
            print(f"[runner] {name} crashed: {e}", flush=True)
            traceback.print_exc()
    return inner

def start(target, name):
    t = threading.Thread(target=wrap(name, target), name=name, daemon=True)
    t.start()
    return t

if __name__ == "__main__":
    threads = [
        start(run_news,   "news"),
        start(run_quotes, "quotes"),
    ]
    if RUN_REDDIT:
        threads.append(start(run_reddit, "reddit"))

    while True:
        for t in threads:
            if not t.is_alive():
                print(f"[runner] WARNING: thread {t.name} is not alive", flush=True)
        time.sleep(5)
