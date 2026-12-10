"""Azure mode tests with an in-memory blob store (no Azure account needed)."""

from __future__ import annotations

import io
import json
from datetime import date, timedelta

import httpx
import pandas as pd
import pytest

from istockholder_pipeline import cli
from istockholder_pipeline.config import Settings
from istockholder_pipeline.storage import run_with_blob_store
from test_rerun_and_failure import SEED_NOW, FakeApis, fake_apis  # noqa: F401

RAW, CLEAN = "istockholder-raw", "istockholder-clean"


class MemoryBlobStore:
    def __init__(self):
        self.blobs: dict[tuple[str, str], bytes] = {}
        self.uploads: list[tuple[str, str]] = []

    def download(self, container, name):
        return self.blobs.get((container, name))

    def upload(self, container, name, data):
        self.blobs[(container, name)] = data
        self.uploads.append((container, name))

    def names(self, container):
        return sorted(name for c, name in self.blobs if c == container)

    def parquet(self, name):
        return pd.read_parquet(io.BytesIO(self.blobs[(CLEAN, name)]))

    def freshness(self):
        return json.loads(self.blobs[(CLEAN, "freshness.json")])


@pytest.fixture
def azure(fake_apis):
    apis = fake_apis(FakeApis(price_last_day=date(2026, 12, 3),
                              stories=[("a", SEED_NOW - timedelta(hours=1))]))
    # data_dir points nowhere useful on purpose: azure mode must not depend on it.
    return MemoryBlobStore(), apis, Settings(storage="azure", data_dir=None)


def test_consecutive_runs_resume_from_blob_storage(azure):
    store, apis, settings = azure

    first = run_with_blob_store(store, settings, now=SEED_NOW)
    second = run_with_blob_store(store, settings, now=SEED_NOW + timedelta(hours=1), force_prices=True)

    # Every run uses a fresh temporary folder, so a 7-candle request proves history was read back from Azure.
    assert [int(r.url.params["limit"]) for r in apis.requests if r.url.host == "www.bitstamp.net"] == [1000, 7]
    assert first["feeds"]["prices"]["poll_succeeded"] and second["feeds"]["prices"]["poll_succeeded"]

    prices = store.parquet("prices.parquet")
    assert prices.duplicated(["asset_id", "date_utc"]).sum() == 0
    assert len(prices) == first["feeds"]["prices"]["rows"]
    assert store.parquet("news.parquet")["item_id"].duplicated().sum() == 0
    assert store.freshness() == second


def test_raw_and_clean_go_to_separate_containers(azure):
    store, _, settings = azure
    status = run_with_blob_store(store, settings, now=SEED_NOW)

    assert store.names(CLEAN) == ["freshness.json", "news.parquet", "news_latest_20.parquet", "prices.parquet"]
    raw = store.names(RAW)
    assert len(raw) == 2
    assert any(n.startswith("bitstamp_btceur/2026/12/04/") and n.endswith(".json") for n in raw)
    assert any(n.startswith("coindesk_rss/2026/12/04/") and n.endswith(".xml") for n in raw)
    # freshness points at the uploaded blob, not a temporary folder that no longer exists.
    assert status["feeds"]["prices"]["raw_path"].startswith(f"azure://{RAW}/bitstamp_btceur/")
    # freshness.json is uploaded after the data it describes.
    assert [name for c, name in store.uploads if c == CLEAN][-1] == "freshness.json"


def test_price_failure_does_not_reupload_prices(azure):
    store, apis, settings = azure
    run_with_blob_store(store, settings, now=SEED_NOW)
    prices_before = store.blobs[(CLEAN, "prices.parquet")]
    last_success = store.freshness()["feeds"]["prices"]["last_success_at_utc"]
    store.uploads.clear()

    apis.price_error = httpx.ReadTimeout("simulated timeout")
    apis.stories.append(("c", SEED_NOW + timedelta(minutes=30)))
    status = run_with_blob_store(store, settings, now=SEED_NOW + timedelta(hours=1), force_prices=True)

    assert status["feeds"]["prices"]["poll_succeeded"] is False
    assert (CLEAN, "prices.parquet") not in store.uploads
    assert store.blobs[(CLEAN, "prices.parquet")] == prices_before
    assert store.freshness()["feeds"]["prices"]["last_success_at_utc"] == last_success
    assert set(store.parquet("news.parquet")["item_id"]) == {"a", "c"}


def test_news_only_run_leaves_price_blobs_alone(azure):
    store, _, settings = azure
    run_with_blob_store(store, settings, now=SEED_NOW)
    prices_status = store.freshness()["feeds"]["prices"]
    store.uploads.clear()

    run_with_blob_store(store, settings, now=SEED_NOW + timedelta(hours=1), feeds=("news",))

    assert all(not name.startswith("bitstamp_btceur/") for _, name in store.uploads)
    assert (CLEAN, "prices.parquet") not in store.uploads
    assert store.freshness()["feeds"]["prices"] == prices_status


# ---------------------------------------------------------------- CLI / settings

def test_settings_from_env(monkeypatch, tmp_path):
    monkeypatch.setenv("ISTOCK_STORAGE", "azure")
    monkeypatch.setenv("AZURE_STORAGE_ACCOUNT_URL", "https://acct.blob.core.windows.net")
    monkeypatch.setenv("ISTOCK_RAW_CONTAINER", "r")
    monkeypatch.setenv("ISTOCK_CLEAN_CONTAINER", "c")
    monkeypatch.setenv("ISTOCK_DATA_DIR", str(tmp_path))
    settings = Settings.from_env()
    assert (settings.storage, settings.azure_account_url, settings.azure_raw_container,
            settings.azure_clean_container, settings.data_dir) == ("azure", "https://acct.blob.core.windows.net",
                                                                   "r", "c", tmp_path)
    assert Settings.from_env(storage="local").storage == "local"  # CLI flag beats env


def test_defaults_are_local(monkeypatch):
    for name in ("ISTOCK_STORAGE", "AZURE_STORAGE_ACCOUNT_URL", "ISTOCK_DATA_DIR"):
        monkeypatch.delenv(name, raising=False)
    settings = Settings.from_env()
    assert settings.storage == "local" and str(settings.data_dir) == "data"


def test_cli_azure_needs_account_url(monkeypatch, capsys):
    monkeypatch.delenv("AZURE_STORAGE_ACCOUNT_URL", raising=False)
    with pytest.raises(SystemExit) as bad:
        cli.main(["--storage", "azure"])
    assert bad.value.code == 2
    assert "AZURE_STORAGE_ACCOUNT_URL" in capsys.readouterr().err