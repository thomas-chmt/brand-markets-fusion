# /app/runner.py
import time, threading
from reddit_producer import run as run_reddit
from news_producer import run as run_news
from alphavantage_producer import run as run_quotes
import traceback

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
        start(run_reddit, "reddit"),
        start(run_news, "news"),
        start(run_quotes, "quotes"),
    ]
    while True:
        # liveness heartbeat
        for t in threads:
            if not t.is_alive():
                print(f"[runner] WARNING: thread {t.name} is not alive", flush=True)
        time.sleep(5)
