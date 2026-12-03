from __future__ import annotations

import argparse
import json
from pathlib import Path

from .config import Settings
from .pipeline import run


def main() -> None:
    parser = argparse.ArgumentParser(description="Refresh IStockholder BTC/EUR and news feeds")
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--force-prices", action="store_true", help="refresh prices even when the latest day is stored")
    args = parser.parse_args()
    status = run(Settings(data_dir=args.data_dir), force_prices=args.force_prices)
    print(json.dumps(status, indent=2))
    if not all(feed["poll_succeeded"] for feed in status["feeds"].values()):
        raise SystemExit(1)


if __name__ == "__main__":
    main()

