import os, json, argparse, gzip, pathlib
from datetime import timedelta, datetime, timezone
import pandas as pd
import oracledb

ORACLE = dict(
    host=os.getenv("ORACLE_HOST", "oracle"),
    port=int(os.getenv("ORACLE_PORT", "1521")),
    service=os.getenv("ORACLE_SERVICE", "XEPDB1"),
    user=os.getenv("ORACLE_USER", "APP"),
    pwd=os.getenv("ORACLE_PASSWORD", "app_pwd"),
)

def conn():
    oracledb.defaults.fetch_lobs = True
    dsn = oracledb.makedsn(ORACLE["host"], ORACLE["port"], service_name=ORACLE["service"])
    return oracledb.connect(user=ORACLE["user"], password=ORACLE["pwd"], dsn=dsn)

def fetch_rows(hours: float):
    sql = """
      SELECT topic, ingest_ts, ts, json
      FROM APP.SIGNALS_RAW
      WHERE ingest_ts > SYSTIMESTAMP - NUMTODSINTERVAL(:h,'HOUR')
      ORDER BY ingest_ts
    """
    with conn() as c:
        cur = c.cursor()
        cur.arraysize = 1000
        cur.execute(sql, h=float(hours))
        for topic, ingest_ts, ts_s, j in cur:
            if hasattr(j, "read"):  # CLOB
                j = j.read()
            yield topic, ingest_ts, ts_s, j

def write_ndjson(out_dir: pathlib.Path, hours: float):
    out_dir.mkdir(parents=True, exist_ok=True)
    files = {
        "news.headlines.raw": gzip.open(out_dir / "news.headlines.raw.ndjson.gz", "wt", encoding="utf-8"),
        "social.reddit.raw":  gzip.open(out_dir / "social.reddit.raw.ndjson.gz",  "wt", encoding="utf-8"),
        "market.quotes.raw":  gzip.open(out_dir / "market.quotes.raw.ndjson.gz",  "wt", encoding="utf-8"),
    }
    try:
        for topic, ingest_ts, ts_s, j in fetch_rows(hours):
            rec = {
                "topic": topic,
                "ingest_ts": ingest_ts.astimezone(timezone.utc).isoformat(),
                "ts": ts_s,
                "json": json.loads(j) if isinstance(j, str) else j
            }
            f = files.get(topic)
            if f:
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    finally:
        for f in files.values(): f.close()

def make_processed(out_dir: pathlib.Path):

    def read_ndjson(path):
        rows = []
        if not path.exists(): return rows
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            for line in fh:
                try: rows.append(json.loads(line))
                except: pass
        return rows

    quotes = read_ndjson(out_dir / "market.quotes.raw.ndjson.gz")
    texts  = read_ndjson(out_dir / "social.reddit.raw.ndjson.gz") + \
             read_ndjson(out_dir / "news.headlines.raw.ndjson.gz")

    if quotes:
        q = pd.DataFrame([{
            "ts": r["json"].get("ts") or r["ts"],
            "ticker": r["json"].get("ticker"),
            "price": r["json"].get("price"),
        } for r in quotes])
        q["ts"] = pd.to_datetime(q["ts"].str.replace("T"," ", regex=False), utc=True, errors="coerce")
        q["price"] = pd.to_numeric(q["price"], errors="coerce")
        q = q.dropna(subset=["ts","ticker","price"]).sort_values("ts")
        last = (q.set_index("ts")
                  .groupby("ticker")["price"]
                  .resample("5T")
                  .last()
                  .dropna()
                  .reset_index())
        last.to_csv(out_dir / "prices_5m.csv", index=False)
    if texts:
        t = pd.DataFrame([{
            "ts": r["json"].get("ts") or r["ts"],
            "ticker": r["json"].get("ticker"),
            "topic": r.get("topic"),
        } for r in texts])
        t["ts"] = pd.to_datetime(t["ts"].str.replace("T"," ", regex=False), utc=True, errors="coerce")
        t = t.dropna(subset=["ts"])
        t["bin"] = t["ts"].dt.floor("5T")
        grp = (t.groupby(["ticker","bin","topic"])
                 .size().reset_index(name="posts"))
        grp.to_csv(out_dir / "text_counts_5m.csv", index=False)

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--hours", type=float, default=48, help="lookback window to export")
    ap.add_argument("--out", type=str, default="./exports", help="output directory")
    args = ap.parse_args()

    out = pathlib.Path(args.out)
    print(f"Exporting last {args.hours}h to {out.resolve()} ...")
    write_ndjson(out, args.hours)
    make_processed(out)
    print("Done.")
