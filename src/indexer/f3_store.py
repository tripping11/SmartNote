from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Optional, Protocol

import hashlib
import json
import os
import time


STORE_SCHEMA_VERSION = 1


class StoreError(RuntimeError):
    pass


class StoreLoadError(StoreError):
    pass


class StoreWriteError(StoreError):
    pass


class SchemaVersionMismatch(StoreLoadError):
    pass


class SnapshotNotSerializableError(StoreWriteError):
    pass


@dataclass(frozen=True)
class StorageConfig:
    backend: str
    path: Path
    schema_version: int = STORE_SCHEMA_VERSION
    fsync: bool = True
    sqlite_journal_mode: str = "WAL"
    sqlite_synchronous: str = "NORMAL"


class MetadataStore(Protocol):
    def load(self) -> Optional[dict]:
        ...

    def save(self, snapshot: dict, failpoint: Optional[Callable[[str], None]] = None) -> None:
        ...

    def exists(self) -> bool:
        ...

    def close(self) -> None:
        ...


def _canonical_json(obj: Any) -> str:
    try:
        return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    except TypeError as exc:
        raise SnapshotNotSerializableError(str(exc)) from exc


def _sha256_hex(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def make_persistable_snapshot(snapshot: dict) -> dict:
    entries = snapshot.get("entries", {})
    new_entries: dict[str, Any] = {}
    for doc_id, payload in entries.items():
        payload_copy = dict(payload)
        fp = payload_copy.get("fingerprint")
        if isinstance(fp, dict):
            fp_copy = dict(fp)
            fp_copy.pop("text", None)
            payload_copy["fingerprint"] = fp_copy
        new_entries[doc_id] = payload_copy
    sanitized = dict(snapshot)
    sanitized["entries"] = new_entries
    return sanitized


class JsonMetadataStore:
    def __init__(self, config: StorageConfig) -> None:
        self._config = config

    def exists(self) -> bool:
        return self._config.path.exists()

    def load(self) -> Optional[dict]:
        path = self._config.path
        if not path.exists():
            return None
        try:
            envelope = json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:
            raise StoreLoadError("failed to parse json") from exc
        if envelope.get("store_schema_version") != self._config.schema_version:
            raise SchemaVersionMismatch("store schema version mismatch")
        payload = envelope.get("payload")
        payload_json = _canonical_json(payload)
        payload_sha = _sha256_hex(payload_json)
        if payload_sha != envelope.get("payload_sha256"):
            raise StoreLoadError("payload checksum mismatch")
        return payload

    def save(self, snapshot: dict, failpoint: Optional[Callable[[str], None]] = None) -> None:
        raise NotImplementedError

    def close(self) -> None:
        return None
