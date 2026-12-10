from __future__ import annotations

import argparse
import json
from pathlib import Path

from .config import Settings
from .pipeline import FEEDS, run


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Refresh IStockholder BTC/EUR and news feeds")
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--force-prices", action="store_true", help="refresh prices even when the latest day is stored")
    parser.add_argument("--feed", choices=[*FEEDS, "both"], default="both",
                        help="which feed to refresh (default: both); the other feed's files and status are left as they are")
    args = parser.parse_args(argv)
    feeds = FEEDS if args.feed == "both" else (args.feed,)
    status = run(Settings(data_dir=args.data_dir), force_prices=args.force_prices, feeds=feeds)
    print(json.dumps(status, indent=2))
    # Only the feeds polled in this run decide the exit code.
    if not all(status["feeds"][name]["poll_succeeded"] for name in feeds):
        raise SystemExit(1)


if __name__ == "__main__":
    main()