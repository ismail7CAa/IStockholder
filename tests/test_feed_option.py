"""Tests for the --feed prices|news|both option."""

from __future__ import annotations

import json
from datetime import date, timedelta

import pytest

from istockholder_pipeline import cli
from istockholder_pipeline.config import Settings
from istockholder_pipeline.pipeline import run
from test_rerun_and_failure import (BITSTAMP_HOST, COINDESK_HOST, SEED_NOW, FakeApis,  # noqa: F401
                                    clean, fake_apis)


def freshness(data_dir):
    return json.loads(clean(data_dir, "freshness.json").read_text())["feeds"]


def hosts(apis: FakeApis) -> list[str]:
    return [r.url.host for r in apis.requests]


@pytest.fixture
def seeded(tmp_path, fake_apis):
    """Both feeds seeded by one successful run; returns (settings, apis)."""
    settings = Settings(data_dir=tmp_path)
    apis = fake_apis(FakeApis(price_last_day=date(2026, 12, 3),
                              stories=[("a", SEED_NOW - timedelta(hours=1))]))
    run(settings, now=SEED_NOW)
    apis.requests.clear()
    return settings, apis


def test_news_only_leaves_prices_untouched(seeded):
    settings, apis = seeded
    data_dir = settings.data_dir
    prices_before = clean(data_dir, "prices.parquet").read_bytes()
    prices_status_before = freshness(data_dir)["prices"]
    apis.stories = [("a", SEED_NOW - timedelta(hours=1)), ("b", SEED_NOW + timedelta(minutes=30))]

    status = run(settings, now=SEED_NOW + timedelta(hours=1), force_prices=True, feeds=("news",))

    assert hosts(apis) == [COINDESK_HOST]  # Bitstamp never called, even with force_prices
    assert clean(data_dir, "prices.parquet").read_bytes() == prices_before
    assert freshness(data_dir)["prices"] == prices_status_before
    assert status["feeds"]["prices"] == prices_status_before
    assert status["feeds"]["news"]["poll_succeeded"] and status["feeds"]["news"]["new_items"] == 1


def test_prices_only_leaves_news_untouched(seeded):
    settings, apis = seeded
    data_dir = settings.data_dir
    news_before = clean(data_dir, "news.parquet").read_bytes()
    latest_before = clean(data_dir, "news_latest_20.parquet").read_bytes()
    news_status_before = freshness(data_dir)["news"]

    status = run(settings, now=SEED_NOW + timedelta(hours=1), force_prices=True, feeds=("prices",))

    assert hosts(apis) == [BITSTAMP_HOST]
    assert clean(data_dir, "news.parquet").read_bytes() == news_before
    assert clean(data_dir, "news_latest_20.parquet").read_bytes() == latest_before
    assert freshness(data_dir)["news"] == news_status_before
    assert status["feeds"]["prices"]["poll_succeeded"]


def test_single_feed_on_empty_dir_writes_only_that_feed(tmp_path, fake_apis):
    apis = fake_apis(FakeApis(price_last_day=date(2026, 12, 3),
                              stories=[("a", SEED_NOW - timedelta(hours=1))]))

    status = run(Settings(data_dir=tmp_path), now=SEED_NOW, feeds=("news",))

    assert hosts(apis) == [COINDESK_HOST]
    assert list(status["feeds"]) == ["news"]
    assert not clean(tmp_path, "prices.parquet").exists()
    assert not (tmp_path / "raw" / "bitstamp_btceur").exists()


def test_run_rejects_unknown_feed(tmp_path):
    with pytest.raises(ValueError, match="feeds must be"):
        run(Settings(data_dir=tmp_path), feeds=("weather",))


# ---------------------------------------------------------------- CLI wiring

@pytest.fixture
def fake_run(monkeypatch):
    """Replace run() in the CLI: prices succeeded this time, news failed on an earlier run."""
    calls = []

    def fake(settings, force_prices, feeds):
        calls.append({"data_dir": settings.data_dir, "force_prices": force_prices, "feeds": feeds})
        return {"generated_at_utc": "x", "feeds": {"prices": {"poll_succeeded": True},
                                                   "news": {"poll_succeeded": False}}}

    monkeypatch.setattr(cli, "run", fake)
    return calls


@pytest.mark.parametrize("argv, feeds", [([], ("prices", "news")),
                                         (["--feed", "both"], ("prices", "news")),
                                         (["--feed", "prices"], ("prices",)),
                                         (["--feed", "news"], ("news",))])
def test_cli_maps_feed_option(fake_run, argv, feeds, tmp_path):
    try:
        cli.main(["--data-dir", str(tmp_path), "--force-prices", *argv])
    except SystemExit:
        pass
    assert fake_run == [{"data_dir": tmp_path, "force_prices": True, "feeds": feeds}]


def test_cli_exit_code_counts_only_selected_feeds(fake_run, tmp_path):
    cli.main(["--data-dir", str(tmp_path), "--feed", "prices"])  # old news failure ignored: no exit
    with pytest.raises(SystemExit) as failed:
        cli.main(["--data-dir", str(tmp_path), "--feed", "both"])
    assert failed.value.code == 1


def test_cli_rejects_unknown_feed(tmp_path):
    with pytest.raises(SystemExit) as bad:
        cli.main(["--data-dir", str(tmp_path), "--feed", "weather"])
    assert bad.value.code == 2