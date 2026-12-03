from __future__ import annotations

from datetime import datetime
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import feedparser
import httpx
import pandas as pd

from .config import Settings
from .io import atomic_parquet, snapshot_path, write_raw

NEWS_COLUMNS = ["item_id", "title", "publisher", "published_at_utc", "url"]


def normalize_url(url: str) -> str:
    parts = urlsplit(url.strip())
    query = [(key, value) for key, value in parse_qsl(parts.query) if not key.lower().startswith("utm_")]
    return urlunsplit((parts.scheme.lower(), parts.netloc.lower(), parts.path.rstrip("/"), urlencode(query), ""))


def parse_news(content: bytes, settings: Settings) -> pd.DataFrame:
    feed = feedparser.parse(content)
    if feed.bozo and not feed.entries:
        raise ValueError(f"Invalid CoinDesk RSS: {feed.bozo_exception}")
    records = []
    for entry in feed.entries:
        url = normalize_url(entry.get("link", ""))
        title = str(entry.get("title", "")).strip()
        published = entry.get("published_parsed") or entry.get("updated_parsed")
        if not title or not url or not published:
            continue
        timestamp = pd.Timestamp(*published[:6], tz="UTC")
        item_id = str(entry.get("id") or entry.get("guid") or url).strip()
        records.append({"item_id": item_id, "title": title, "publisher": settings.news_publisher,
                        "published_at_utc": timestamp, "url": url})
    frame = pd.DataFrame(records, columns=NEWS_COLUMNS)
    if frame.empty:
        return frame
    return frame.drop_duplicates("item_id", keep="first").sort_values("published_at_utc", ascending=False).reset_index(drop=True)


def refresh_news(client: httpx.Client, settings: Settings, now: datetime) -> dict:
    response = client.get(settings.coindesk_url)
    response.raise_for_status()
    raw_path = snapshot_path(settings.data_dir, "coindesk_rss", "xml", now)
    write_raw(raw_path, response.content)
    latest = parse_news(response.content, settings)
    path = settings.data_dir / "clean" / "news.parquet"
    existing = pd.read_parquet(path) if path.exists() else pd.DataFrame(columns=NEWS_COLUMNS)
    known = set(existing["item_id"].astype(str)) if not existing.empty else set()
    new_items = int((~latest["item_id"].isin(known)).sum()) if not latest.empty else 0
    combined = latest.copy() if existing.empty else pd.concat([existing, latest], ignore_index=True)
    combined = combined.drop_duplicates("item_id", keep="last").sort_values("published_at_utc", ascending=False).reset_index(drop=True)
    atomic_parquet(combined, path)
    atomic_parquet(combined.head(20), settings.data_dir / "clean" / "news_latest_20.parquet")
    latest_at = combined["published_at_utc"].max().isoformat() if not combined.empty else None
    return {"rows": len(combined), "new_items": new_items, "latest_published_at": latest_at, "raw_path": str(raw_path)}

