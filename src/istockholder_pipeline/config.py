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

