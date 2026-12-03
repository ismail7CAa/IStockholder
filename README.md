# IStockholder data pipeline

Juliana, see the [testing and packaging handoff](README-Juliana.md) for your part of the pipeline work.

Produces three app-facing artifacts:

- `data/clean/prices.parquet` — **Bitstamp BTC/EUR daily close** history (and OHLCV)
- `data/clean/news_latest_20.parquet` — latest 20 CoinDesk stories (`news.parquet` retains deduplicated history)
- `data/clean/freshness.json` — independent success/freshness state for prices and news

Raw HTTP responses are retained under `data/raw/<feed>/YYYY/MM/DD/`. Clean outputs are replaced atomically. Price identity is `(asset_id, date_utc)`, leaving room for a later ETF source.

## Run locally

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e '.[dev]'
istockholder-pipeline
pytest
```

Use `istockholder-pipeline --force-prices` to exercise the overlapping price merge even when the latest completed UTC day is already present. Normal hourly runs skip the price request until a new completed day is due; news is always polled.

The first run requests up to 1,000 completed daily candles. Later runs overlap seven candles; if stored data is older, the request widens (up to Bitstamp's 1,000-row limit) and refuses to publish unless the recoverable gap is closed. Missing dates elsewhere remain absent and are reported in freshness metadata.

For deployment, run the same command hourly in an Azure Container Apps Job with a UTC cron schedule. The local filesystem adapter is intentionally isolated behind `io.py`; Azure private-container persistence can be added without changing normalization or validation.
