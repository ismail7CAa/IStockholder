"""Rerun and failure tests for the IStockholder pipeline (handoff steps 3 and 4).

No real network: every HTTP call goes through an httpx.MockTransport.
"""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta
from email.utils import format_datetime
from pathlib import Path

import httpx
import pandas as pd
import pytest

from istockholder_pipeline import pipeline
from istockholder_pipeline.config import Settings
from istockholder_pipeline.pipeline import run

BITSTAMP_HOST = "www.bitstamp.net"
COINDESK_HOST = "www.coindesk.com"
MAX_CANDLES = 30  # keep the fake history small; the real API serves up to 1000


# ---------------------------------------------------------------- fake responses

def bitstamp_body(last_day: date, limit: int) -> bytes:
    """Valid daily candles ending at last_day, like Bitstamp's /ohlc endpoint."""
    count = min(limit, MAX_CANDLES)
    candles = []
    for offset in range(count - 1, -1, -1):
        day = last_day - timedelta(days=offset)
        ts = int(datetime(day.year, day.month, day.day, tzinfo=UTC).timestamp())
        price = 60_000 + day.toordinal() % 100  # same day -> same price on every call
        candles.append({"timestamp": str(ts), "open": str(price), "high": str(price + 50),
                        "low": str(price - 50), "close": str(price + 10), "volume": "12.5"})
    return json.dumps({"data": {"pair": "BTC/EUR", "ohlc": candles}}).encode()


def rss_body(stories: list[tuple[str, datetime]]) -> bytes:
    items = "".join(
        f"<item><guid>{guid}</guid><title>Story {guid}</title>"
        f"<link>https://www.coindesk.com/markets/{guid}/</link>"
        f"<pubDate>{format_datetime(published, usegmt=True)}</pubDate></item>"
        for guid, published in stories
    )
    return f'<rss version="2.0"><channel><title>CoinDesk</title>{items}</channel></rss>'.encode()


class FakeApis:
    """Routes requests by host and records them so tests can inspect them."""

    def __init__(self, price_last_day: date, stories: list[tuple[str, datetime]]):
        self.price_last_day = price_last_day
        self.stories = stories
        self.price_error: Exception | None = None
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if request.url.host == BITSTAMP_HOST:
            if self.price_error is not None:
                raise self.price_error
            limit = int(request.url.params["limit"])
            return httpx.Response(200, content=bitstamp_body(self.price_last_day, limit))
        if request.url.host == COINDESK_HOST:
            return httpx.Response(200, content=rss_body(self.stories),
                                  headers={"content-type": "application/rss+xml"})
        return httpx.Response(404)

    def price_limits(self) -> list[int]:
        return [int(r.url.params["limit"]) for r in self.requests if r.url.host == BITSTAMP_HOST]


@pytest.fixture
def fake_apis(monkeypatch):
    """Make pipeline.run() use a MockTransport instead of the network."""
    real_client = httpx.Client

    def install(apis: FakeApis) -> FakeApis:
        transport = httpx.MockTransport(apis)
        monkeypatch.setattr(pipeline.httpx, "Client",
                            lambda **kwargs: real_client(transport=transport, **kwargs))
        return apis

    return install


# ---------------------------------------------------------------- helpers

def clean(data_dir: Path, name: str) -> Path:
    return data_dir / "clean" / name


def raw_files(data_dir: Path, feed: str, suffix: str) -> list[Path]:
    return sorted((data_dir / "raw" / feed).rglob(f"*.{suffix}"))


SEED_NOW = datetime(2026, 12, 4, 13, 0, tzinfo=UTC)


# ---------------------------------------------------------------- step 3: rerun

def test_rerun_is_idempotent(tmp_path, fake_apis):
    settings = Settings(data_dir=tmp_path)
    stories = [("a", SEED_NOW - timedelta(hours=2)), ("b", SEED_NOW - timedelta(hours=1))]
    apis = fake_apis(FakeApis(price_last_day=date(2026, 12, 3), stories=stories))

    first = run(settings, now=SEED_NOW)
    prices_after_first = pd.read_parquet(clean(tmp_path, "prices.parquet"))

    second = run(settings, now=SEED_NOW + timedelta(hours=1), force_prices=True)
    prices = pd.read_parquet(clean(tmp_path, "prices.parquet"))
    news = pd.read_parquet(clean(tmp_path, "news.parquet"))

    # Both runs succeed for both feeds.
    for status in (first, second):
        assert status["feeds"]["prices"]["poll_succeeded"], status["feeds"]["prices"]
        assert status["feeds"]["news"]["poll_succeeded"], status["feeds"]["news"]

    # First run asks for full history, the forced rerun asks for an overlapping 7-day window.
    assert apis.price_limits() == [1000, 7]
    assert second["feeds"]["prices"]["fetched_rows"] == 7

    # Overlap is merged, not appended: no duplicate keys, same row count, same values.
    assert prices.duplicated(["asset_id", "date_utc"]).sum() == 0
    assert len(prices) == len(prices_after_first) == MAX_CANDLES
    pd.testing.assert_frame_equal(prices, prices_after_first)
    assert second["feeds"]["prices"]["gaps"] == []

    # Same RSS twice: zero new stories is still a successful poll, and no duplicate item_id.
    assert news["item_id"].duplicated().sum() == 0
    assert sorted(news["item_id"]) == ["a", "b"]
    assert second["feeds"]["news"]["new_items"] == 0

    # Each run leaves its own raw snapshot per feed.
    assert len(raw_files(tmp_path, "bitstamp_btceur", "json")) == 2
    assert len(raw_files(tmp_path, "coindesk_rss", "xml")) == 2

    # freshness.json on disk matches what run() returned.
    on_disk = json.loads(clean(tmp_path, "freshness.json").read_text())
    assert on_disk == second


# ---------------------------------------------------------------- step 4: failure

def test_price_timeout_keeps_prices_and_news_still_updates(tmp_path, fake_apis):
    settings = Settings(data_dir=tmp_path)
    apis = fake_apis(FakeApis(price_last_day=date(2026, 12, 3),
                              stories=[("a", SEED_NOW - timedelta(hours=1))]))

    # Seed both datasets with a successful run.
    seed = run(settings, now=SEED_NOW)
    assert seed["feeds"]["prices"]["poll_succeeded"] and seed["feeds"]["news"]["poll_succeeded"]
    prices_bytes_before = clean(tmp_path, "prices.parquet").read_bytes()
    seed_prices = seed["feeds"]["prices"]

    # Next run: Bitstamp times out, CoinDesk returns one new story.
    retry_now = SEED_NOW + timedelta(hours=20)
    apis.price_error = httpx.ReadTimeout("simulated timeout")
    apis.stories = [("a", SEED_NOW - timedelta(hours=1)), ("c", retry_now - timedelta(minutes=10))]

    status = run(settings, now=retry_now, force_prices=True)
    prices_status = status["feeds"]["prices"]
    news_status = status["feeds"]["news"]

    # Prices: failure is reported, saved data untouched.
    assert prices_status["poll_succeeded"] is False
    assert prices_status["error"].startswith("ReadTimeout")
    assert clean(tmp_path, "prices.parquet").read_bytes() == prices_bytes_before
    assert prices_status["last_success_at_utc"] == seed_prices["last_success_at_utc"]
    assert prices_status["last_attempt_at_utc"] == retry_now.isoformat()
    assert prices_status["last_attempt_at_utc"] > seed_prices["last_attempt_at_utc"]
    assert prices_status["rows"] == seed_prices["rows"]  # previous stats carried over
    assert len(raw_files(tmp_path, "bitstamp_btceur", "json")) == 1  # no snapshot for the failed call

    # News: the price failure does not block it.
    assert news_status["poll_succeeded"] is True
    assert news_status["error"] is None
    assert news_status["new_items"] == 1
    assert news_status["last_success_at_utc"] == retry_now.isoformat()
    news = pd.read_parquet(clean(tmp_path, "news.parquet"))
    latest_20 = pd.read_parquet(clean(tmp_path, "news_latest_20.parquet"))
    assert set(news["item_id"]) == {"a", "c"}
    assert latest_20.iloc[0]["item_id"] == "c"

    # The failure is persisted, so the next run (and monitoring) can see it.
    on_disk = json.loads(clean(tmp_path, "freshness.json").read_text())
    assert on_disk["feeds"]["prices"]["poll_succeeded"] is False
    assert on_disk["feeds"]["prices"]["last_success_at_utc"] == seed_prices["last_success_at_utc"]