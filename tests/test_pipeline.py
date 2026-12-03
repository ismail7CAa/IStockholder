import pytest

from istockholder_pipeline.config import Settings
from istockholder_pipeline.news import normalize_url, parse_news
from istockholder_pipeline.prices import date_gaps, normalize_prices


def test_prices_normalize_and_report_gaps():
    rows = [
        {"timestamp": "1704067200", "open": "10", "high": "12", "low": "9", "close": "11", "volume": "2"},
        {"timestamp": "1704240000", "open": "11", "high": "13", "low": "10", "close": "12", "volume": "3"},
    ]
    frame = normalize_prices(rows, Settings())
    assert frame.asset_id.tolist() == ["BTC", "BTC"]
    assert date_gaps(frame) == ["2024-01-02"]


def test_prices_reject_bad_candle():
    rows = [{"timestamp": "1704067200", "open": "8", "high": "12", "low": "9", "close": "11", "volume": "2"}]
    with pytest.raises(ValueError, match="invalid candle"):
        normalize_prices(rows, Settings())


def test_news_deduplicates_id_and_cleans_tracking_url():
    xml = b'''<rss version="2.0"><channel><title>CoinDesk</title>
      <item><guid>x</guid><title> Story </title><link>https://EXAMPLE.com/a/?utm_source=x&amp;b=2</link><pubDate>Mon, 01 Jan 2024 12:00:00 GMT</pubDate></item>
      <item><guid>x</guid><title>Story copy</title><link>https://example.com/a</link><pubDate>Mon, 01 Jan 2024 13:00:00 GMT</pubDate></item>
    </channel></rss>'''
    frame = parse_news(xml, Settings())
    assert len(frame) == 1
    assert frame.iloc[0].url == "https://example.com/a?b=2"
    assert normalize_url("https://x.test/a/?utm_medium=y") == "https://x.test/a"

