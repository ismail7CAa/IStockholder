from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import httpx
import pandas as pd

from .config import Settings
from .io import atomic_parquet, snapshot_path, write_raw

PRICE_COLUMNS = ["asset_id", "date_utc", "open", "high", "low", "close", "volume", "currency", "source"]
KEY = ["asset_id", "date_utc"]


def fetch_prices(client: httpx.Client, settings: Settings, limit: int, now: datetime) -> tuple[pd.DataFrame, Path]:
    response = client.get(settings.bitstamp_url, params={
        "step": 86400, "limit": limit, "exclude_current_candle": "true"
    })
    response.raise_for_status()
    raw_path = snapshot_path(settings.data_dir, "bitstamp_btceur", "json", now)
    write_raw(raw_path, response.content)
    payload = response.json()
    rows = payload.get("data", {}).get("ohlc")
    if not isinstance(rows, list):
        raise ValueError("Bitstamp response has no data.ohlc list")
    return normalize_prices(rows, settings), raw_path


def normalize_prices(rows: list[dict], settings: Settings) -> pd.DataFrame:
    frame = pd.DataFrame(rows)
    required = {"timestamp", "open", "high", "low", "close", "volume"}
    missing = required.difference(frame.columns)
    if missing:
        raise ValueError(f"Bitstamp rows missing fields: {sorted(missing)}")
    for column in ("open", "high", "low", "close", "volume"):
        frame[column] = pd.to_numeric(frame[column], errors="coerce")
    frame["date_utc"] = pd.to_datetime(pd.to_numeric(frame["timestamp"], errors="coerce"), unit="s", utc=True).dt.floor("D")
    frame["asset_id"] = settings.price_asset_id
    frame["currency"] = settings.price_currency
    frame["source"] = settings.price_source
    frame = frame[PRICE_COLUMNS]
    numeric = frame[["open", "high", "low", "close", "volume"]]
    valid = numeric.notna().all(axis=1)
    valid &= numeric.map(lambda value: value == value and abs(value) != float("inf")).all(axis=1)
    valid &= (frame[["open", "high", "low", "close"]] > 0).all(axis=1)
    valid &= frame["volume"] >= 0
    valid &= frame["low"] <= frame["high"]
    valid &= frame["open"].between(frame["low"], frame["high"], inclusive="both")
    valid &= frame["close"].between(frame["low"], frame["high"], inclusive="both")
    invalid_count = int((~valid).sum())
    if invalid_count:
        raise ValueError(f"Bitstamp returned {invalid_count} invalid candle(s); refusing to publish")
    return frame.drop_duplicates(KEY, keep="last").sort_values(KEY).reset_index(drop=True)


def date_gaps(frame: pd.DataFrame) -> list[str]:
    gaps: list[str] = []
    for _, group in frame.groupby("asset_id"):
        dates = pd.DatetimeIndex(group["date_utc"].sort_values())
        if len(dates) < 2:
            continue
        expected = pd.date_range(dates[0], dates[-1], freq="D", tz="UTC")
        gaps.extend(day.date().isoformat() for day in expected.difference(dates))
    return gaps


def refresh_prices(client: httpx.Client, settings: Settings, now: datetime) -> dict:
    path = settings.data_dir / "clean" / "prices.parquet"
    existing = pd.read_parquet(path) if path.exists() else pd.DataFrame(columns=PRICE_COLUMNS)
    limit = 1000 if existing.empty else 7
    if not existing.empty:
        last_day = pd.Timestamp(existing["date_utc"].max())
        completed_day = pd.Timestamp(now.astimezone(UTC).date(), tz="UTC") - pd.Timedelta(days=1)
        missing_days = max(0, (completed_day - last_day).days)
        if missing_days >= limit:
            limit = min(1000, missing_days + 7)
    latest, raw_path = fetch_prices(client, settings, limit, now)
    combined = latest.copy() if existing.empty else pd.concat([existing, latest], ignore_index=True)
    combined = combined.drop_duplicates(KEY, keep="last").sort_values(KEY).reset_index(drop=True)
    gaps = date_gaps(combined)
    # A wider refresh must cover the whole recoverable gap before publication.
    if not existing.empty and limit > 7:
        old_last = pd.Timestamp(existing["date_utc"].max())
        new_days = combined.loc[combined["date_utc"] > old_last, "date_utc"]
        if len(new_days) and len(pd.date_range(old_last + pd.Timedelta(days=1), new_days.max(), freq="D", tz="UTC").difference(new_days)):
            raise ValueError("Wider Bitstamp refresh did not close the stored-history gap")
    atomic_parquet(combined, path)
    return {
        "rows": len(combined), "fetched_rows": len(latest), "first_date": combined["date_utc"].min().date().isoformat(),
        "last_date": combined["date_utc"].max().date().isoformat(), "gaps": gaps, "raw_path": str(raw_path),
    }

