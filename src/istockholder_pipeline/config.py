from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    data_dir: Path = Path("data")
    bitstamp_url: str = "https://www.bitstamp.net/api/v2/ohlc/btceur/"
    coindesk_url: str = "https://www.coindesk.com/arc/outboundfeeds/rss/"
    request_timeout_seconds: float = 20.0
    price_asset_id: str = "BTC"
    price_currency: str = "EUR"
    price_source: str = "bitstamp"
    news_publisher: str = "CoinDesk"
    price_stale_after_hours: int = 49
    news_stale_after_hours: int = 3
    # Storage: "local" (files under data_dir) or "azure" (private Blob Storage containers).
    storage: str = "local"
    azure_account_url: str | None = None
    azure_raw_container: str = "istockholder-raw"
    azure_clean_container: str = "istockholder-clean"

    @classmethod
    def from_env(cls, **overrides) -> "Settings":
        """Read storage settings from ISTOCK_* / AZURE_* environment variables."""
        values = {
            "data_dir": Path(os.environ.get("ISTOCK_DATA_DIR", "data")),
            "storage": os.environ.get("ISTOCK_STORAGE", "local"),
            "azure_account_url": os.environ.get("AZURE_STORAGE_ACCOUNT_URL") or None,
            "azure_raw_container": os.environ.get("ISTOCK_RAW_CONTAINER", cls.azure_raw_container),
            "azure_clean_container": os.environ.get("ISTOCK_CLEAN_CONTAINER", cls.azure_clean_container),
        }
        values.update({key: value for key, value in overrides.items() if value is not None})
        return cls(**values)