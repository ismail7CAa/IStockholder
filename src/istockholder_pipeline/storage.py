"""Azure Blob Storage mode.

The pipeline itself always works on a local folder. In Azure mode this module wraps a run:

1. download the clean outputs (history + freshness) from the clean container into a temporary folder,
2. run the normal pipeline there, so merging works exactly as it does locally,
3. upload the new raw snapshots to the raw container, then the clean files that changed,
   with freshness.json last, so it never describes data that has not been uploaded yet.

A brand-new container therefore resumes from whatever an earlier run left in Azure.
Run one job at a time (Container Apps job parallelism 1): two overlapping runs would each
upload their own merge and the later upload wins.
"""

from __future__ import annotations

import tempfile
from dataclasses import replace
from pathlib import Path
from typing import Protocol

from .config import Settings
from .io import atomic_json
from .pipeline import run

# freshness.json must stay last: it is uploaded only after the data it describes.
CLEAN_FILES = ("prices.parquet", "news.parquet", "news_latest_20.parquet", "freshness.json")


class BlobStore(Protocol):
    def download(self, container: str, name: str) -> bytes | None: ...
    def upload(self, container: str, name: str, data: bytes) -> None: ...


class AzureBlobStore:
    """Private containers, Microsoft Entra ID auth only (no account keys or SAS tokens).

    DefaultAzureCredential picks up `az login` on a developer machine and the managed
    identity inside Azure (set AZURE_CLIENT_ID for a user-assigned identity).
    """

    def __init__(self, account_url: str, credential=None):
        from azure.identity import DefaultAzureCredential
        from azure.storage.blob import BlobServiceClient

        self._service = BlobServiceClient(account_url, credential=credential or DefaultAzureCredential())

    def download(self, container: str, name: str) -> bytes | None:
        from azure.core.exceptions import ResourceNotFoundError

        try:
            return self._service.get_blob_client(container, name).download_blob().readall()
        except ResourceNotFoundError:
            return None

    def upload(self, container: str, name: str, data: bytes) -> None:
        self._service.get_blob_client(container, name).upload_blob(data, overwrite=True)


def run_with_blob_store(store: BlobStore, settings: Settings, **run_kwargs) -> dict:
    raw_container, clean_container = settings.azure_raw_container, settings.azure_clean_container
    with tempfile.TemporaryDirectory(prefix="istockholder-") as temporary:
        work = Path(temporary)
        work_settings = replace(settings, data_dir=work)
        clean_dir, raw_dir = work / "clean", work / "raw"
        clean_dir.mkdir(parents=True)

        # 1. Resume from the previous outputs in Azure.
        downloaded: dict[str, bytes] = {}
        for name in CLEAN_FILES:
            data = store.download(clean_container, name)
            if data is not None:
                downloaded[name] = data
                (clean_dir / name).write_bytes(data)

        # 2. Normal pipeline run on the local copy.
        status = run(work_settings, **run_kwargs)

        # 3a. Raw snapshots (the folder only holds this run's files).
        uploaded_raw: dict[str, str] = {}
        if raw_dir.exists():
            for path in sorted(p for p in raw_dir.rglob("*") if p.is_file()):
                blob_name = path.relative_to(raw_dir).as_posix()
                store.upload(raw_container, blob_name, path.read_bytes())
                uploaded_raw[str(path)] = f"azure://{raw_container}/{blob_name}"

        # Point freshness at the uploaded snapshots instead of the temporary folder.
        for feed in status["feeds"].values():
            if feed.get("raw_path") in uploaded_raw:
                feed["raw_path"] = uploaded_raw[feed["raw_path"]]
        atomic_json(status, clean_dir / "freshness.json")

        # 3b. Clean outputs that changed, freshness.json last.
        for name in CLEAN_FILES:
            path = clean_dir / name
            if path.exists() and path.read_bytes() != downloaded.get(name):
                store.upload(clean_container, name, path.read_bytes())
    return status