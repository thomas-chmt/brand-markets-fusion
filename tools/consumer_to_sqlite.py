#!/usr/bin/env python3
import argparse, json, os, sqlite3, time
from kafka import KafkaConsumer

# Topics à lire
TOPICS = ["news.headlines.raw", "market.quotes.raw"]

# Schéma minimal pour unifier news/quotes
SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS signals (
  ts TEXT,
  source TEXT,
  brand TEXT,
  ticker TEXT,
  title TEXT,
  text TEXT,
  url TEXT,
  meta TEXT
);
"""

def normalize(msg):
    # msg: dict venant des producers (news/alphavantage)
    ts     = msg.get("timestamp") or msg.get("ts") or msg.get("time") or ""
    source = msg.get("source") or ("AlphaVantage" if "price" in msg or "symbol" in msg else "NewsAPI")
    brand  = msg.get("brand") or msg.get("company") or ""
    ticker = msg.get("ticker") or msg.get("symbol") or ""
    title  = msg.get("title") or msg.get("headline") or (f"Quote {ticker}" if ticker else "")
    text   = msg.get("text") or msg.get("description") or ""
    url    = msg.get("url") or ""
    meta   = json.dumps(msg, ensure_ascii=False)
    return (ts, source, brand, ticker, title, text, url, meta)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--brokers", default=os.getenv("KAFKA_BROKERS","kafka:9092"))
    ap.add_argument("--group", default="sql-bridge")
    ap.add_argument("--dbpath", default="data/signals.db")
    ap.add_argument("--limit", type=int, default=200)
    ap.add_argument("--timeout", type=int, default=20, help="seconds to wait for messages")
    args = ap.parse_args()

    os.makedirs(os.path.dirname(args.dbpath), exist_ok=True)
    conn = sqlite3.connect(args.dbpath)
    cur = conn.cursor()
    cur.execute(SCHEMA_SQL)
    conn.commit()

    consumer = KafkaConsumer(
        *TOPICS,
        bootstrap_servers=args.brokers.split(","),
        group_id=args.group,
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8"))
    )

    inserted = 0
    t0 = time.time()
    for msg in consumer:
        row = normalize(msg.value if isinstance(msg.value, dict) else {})
        cur.execute("INSERT INTO signals (ts,source,brand,ticker,title,text,url,meta) VALUES (?,?,?,?,?,?,?,?)", row)
        inserted += 1
        if inserted % 50 == 0:
            conn.commit()
        if inserted >= args.limit or (time.time() - t0) > args.timeout:
            break

    conn.commit()
    conn.close()
    print(f"Inserted {inserted} rows into {args.dbpath}")

if __name__ == "__main__":
    main()
