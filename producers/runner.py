import os, threading, signal, logging, time
from common.logging_setup import setup_logging

setup_logging()
log = logging.getLogger("runner")

def _spawn(target, name):
    t = threading.Thread(target=target, name=name, daemon=True)
    t.start(); return t

def main():
    threads = []
    if os.getenv("RUN_NEWS","false").lower() == "true":
        from news_producer import run as news_run
        threads.append(_spawn(news_run, "news"))
    if os.getenv("RUN_MARKET","false").lower() == "true":
        from alphavantage_producer import run as market_run
        threads.append(_spawn(market_run, "market"))
    if os.getenv("RUN_REDDIT","false").lower() == "true":
        from reddit_producer import run as reddit_run
        threads.append(_spawn(reddit_run, "reddit"))

    log.info("Producers running: %s", [t.name for t in threads] or ["none"])

    # graceful wait
    stop = False
    def handle(sig, frm):
        nonlocal stop
        log.info("Signal %s received, shutting down...", sig); stop = True
    signal.signal(signal.SIGTERM, handle)
    signal.signal(signal.SIGINT, handle)

    while not stop:
        alive = [t.is_alive() for t in threads]
        if threads and not all(alive):
            dead = [threads[i].name for i,a in enumerate(alive) if not a]
            log.error("Some producers died: %s — container will exit to restart", dead)
            # exit so Docker restarts us
            break
        time.sleep(2)

if __name__ == "__main__":
    main()
