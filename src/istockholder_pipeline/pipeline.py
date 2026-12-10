from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import httpx

from .config import Settings
from .io import atomic_json
from .news import refresh_news
from .prices import refresh_prices


def _price_refresh_due(settings: Settings, now: datetime) -> bool:
    path = settings.data_dir / "clean" / "prices.parquet"
    if not path.exists():
        return True
    import pandas as pd

    stored = pd.read_parquet(path, columns=["date_utc"])
    if stored.empty:
        return True
    yesterday = pd.Timestamp(now.date(), tz="UTC") - pd.Timedelta(days=1)
    return pd.Timestamp(stored["date_utc"].max()) < yesterday


FEEDS = ("prices", "news")


def run(settings: Settings, now: datetime | None = None, force_prices: bool = False,
        feeds: tuple[str, ...] = FEEDS) -> dict:
    unknown = set(feeds) - set(FEEDS)
    if unknown or not feeds:
        raise ValueError(f"feeds must be a non-empty subset of {FEEDS}, got {feeds!r}")
    now = (now or datetime.now(UTC)).astimezone(UTC)
    status_path = settings.data_dir / "clean" / "freshness.json"
    try:
        previous = json.loads(status_path.read_text(encoding="utf-8")).get("feeds", {})
    except (FileNotFoundError, json.JSONDecodeError):
        previous = {}
    # Feeds not selected for this run keep their previous status untouched.
    status: dict = {"generated_at_utc": now.isoformat(),
                    "feeds": {name: previous[name] for name in FEEDS if name not in feeds and name in previous}}
    headers = {"User-Agent": "IStockholder/0.1 data pipeline"}
    with httpx.Client(timeout=settings.request_timeout_seconds, follow_redirects=True, headers=headers) as client:
        for name, operation, stale_hours in (
            ("prices", refresh_prices, settings.price_stale_after_hours),
            ("news", refresh_news, settings.news_stale_after_hours),
        ):
            if name not in feeds:
                continue
            feed = dict(previous.get(name, {}))
            if name == "prices" and not force_prices and not _price_refresh_due(settings, now):
                feed.update({"refresh_due": False, "poll_succeeded": True, "error": None})
                status["feeds"][name] = feed
                continue
            feed.update({"last_attempt_at_utc": now.isoformat(), "poll_succeeded": False, "is_stale": True,
                         "refresh_due": True})
            try:
                result = operation(client, settings, now)
                feed.update(result)
                feed.update({"poll_succeeded": True, "last_success_at_utc": now.isoformat(), "error": None})
                latest = result.get("last_date") or result.get("latest_published_at")
                if latest:
                    latest_dt = datetime.fromisoformat(latest).replace(tzinfo=UTC) if len(latest) == 10 else datetime.fromisoformat(latest)
                    feed["is_stale"] = now - latest_dt > timedelta(hours=stale_hours)
            except Exception as exc:  # each feed reports failure without hiding the other feed
                feed["error"] = f"{type(exc).__name__}: {exc}"
            status["feeds"][name] = feed
    status["feeds"] = {name: status["feeds"][name] for name in FEEDS if name in status["feeds"]}
    atomic_json(status, status_path)
    return status