# IStockholder pipeline handoff for Juliana

Juliana, please take ownership of rerun and failure tests and deployment packaging. The BTC/EUR and CoinDesk fetchers, validation, raw snapshots, and per-feed freshness are already in place. The output contract still needs `daily.parquet` and `latest.json`. Coordinate that change before wiring the packaged job to publish its outputs. The current files are `prices.parquet`, `news.parquet`, `news_latest_20.parquet`, and `freshness.json` under `data/clean/`.

## Verify reruns and failures

From the repository root, use Python 3.11 or newer and a fresh directory for the two runs.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[dev]'
pytest -q
run_dir=$(mktemp -d)
istockholder-pipeline --data-dir "$run_dir"
istockholder-pipeline --data-dir "$run_dir" --force-prices
```

- Confirm the second run fetches overlapping candles, the cleaned price history has zero duplicate `(asset_id, date_utc)` keys, and `news.parquet` has zero duplicate `item_id` values. Check that each run leaves a raw JSON and XML snapshot. A poll with zero new stories should still succeed.
- Add a repeatable pytest test using `tmp_path` and mocked HTTP responses. Seed both datasets with a successful run. On the next run, force the price refresh, raise `httpx.ReadTimeout` for Bitstamp, and return a valid RSS response with a new story for CoinDesk. Check that the price file stays byte-for-byte identical, its last-success time stays the same, and its last-attempt time advances. Check that the new story is published and news records a successful refresh. A one-off simulation already confirmed that a price timeout leaves the saved price file intact while news can still poll.

## Package the pipeline

- Add a CLI option such as `--feed prices|news|both`, with `both` as the default. Keep `--data-dir` and `--force-prices` working. Check that selecting one feed leaves the other feed’s files and status intact.
- Add a Dockerfile that installs the package and exposes the same CLI. Build the image and smoke-test local mode with a mounted data directory so the outputs survive container exit.
- Add a storage setting that defaults to local files and supports Azure Blob Storage. Use separate private containers for raw snapshots and clean outputs. In Azure mode, read the previous history and freshness before merging so a new container can resume from the existing data. Use Azure login for local Azure-mode testing and managed identity for the deployed job. Document the settings and verify that consecutive runs can read back the outputs.

For review, share the test command and results, the Docker smoke-test command, and how you verified Azure reads and writes.
