from __future__ import annotations

import argparse
import json
from pathlib import Path

from .config import Settings
from .pipeline import FEEDS, run


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Refresh IStockholder BTC/EUR and news feeds")
    parser.add_argument("--data-dir", type=Path, default=None,
                        help="local data folder (default: $ISTOCK_DATA_DIR or ./data); unused in azure mode")
    parser.add_argument("--force-prices", action="store_true", help="refresh prices even when the latest day is stored")
    parser.add_argument("--feed", choices=[*FEEDS, "both"], default="both",
                        help="which feed to refresh (default: both); the other feed's files and status are left as they are")
    parser.add_argument("--storage", choices=["local", "azure"], default=None,
                        help="where outputs live (default: $ISTOCK_STORAGE or local)")
    args = parser.parse_args(argv)
    settings = Settings.from_env(data_dir=args.data_dir, storage=args.storage)
    if settings.storage not in ("local", "azure"):
        parser.error(f"ISTOCK_STORAGE must be 'local' or 'azure', got {settings.storage!r}")
    feeds = FEEDS if args.feed == "both" else (args.feed,)

    if settings.storage == "azure":
        if not settings.azure_account_url:
            parser.error("azure storage needs AZURE_STORAGE_ACCOUNT_URL, e.g. https://<account>.blob.core.windows.net")
        from .storage import AzureBlobStore, run_with_blob_store

        status = run_with_blob_store(AzureBlobStore(settings.azure_account_url), settings,
                                     force_prices=args.force_prices, feeds=feeds)
    else:
        status = run(settings, force_prices=args.force_prices, feeds=feeds)

    print(json.dumps(status, indent=2))
    # Only the feeds polled in this run decide the exit code.
    if not all(status["feeds"][name]["poll_succeeded"] for name in feeds):
        raise SystemExit(1)


if __name__ == "__main__":
    main()