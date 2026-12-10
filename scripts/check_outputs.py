import sys, json, pathlib, datetime as dt
import pandas as pd

d = pathlib.Path(sys.argv[1])
clean = d / "clean"

p = pd.read_parquet(clean / "prices.parquet")
n = pd.read_parquet(clean / "news.parquet")
print("== clean ==")
print(f"prices rows: {len(p)}  dup (asset_id,date_utc): {p.duplicated(['asset_id','date_utc']).sum()}")
print(f"prices range: {p['date_utc'].min()} -> {p['date_utc'].max()}")
print(f"news rows:   {len(n)}  dup item_id: {n['item_id'].duplicated().sum()}")

print("\n== raw snapshots ==")
js = sorted(d.rglob("*.json")); js = [f for f in js if "clean" not in f.parts]
xs = sorted(d.rglob("*.xml"))
print(f"raw JSON: {len(js)}   raw XML: {len(xs)}")
for f in js:
    try:
        rows = json.loads(f.read_text())["data"]["ohlc"]
        ts = [int(r["timestamp"]) for r in rows]
        fmt = lambda t: dt.datetime.fromtimestamp(t, dt.timezone.utc).date()
        print(f"  {f.relative_to(d)}: {len(ts)} candles {fmt(min(ts))} -> {fmt(max(ts))}")
    except Exception as e:
        print(f"  {f.relative_to(d)}: (could not read candles: {e})")
for f in xs:
    print(f"  {f.relative_to(d)}")

print("\n== freshness.json ==")
print(json.dumps(json.loads((clean / "freshness.json").read_text()), indent=2))
