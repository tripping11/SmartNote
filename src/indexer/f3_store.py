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
        try:
            for tmp in self._config.path.parent.glob(f"{self._config.path.name}.tmp.*"):
                try:
                    tmp.unlink()
                except Exception:
                    pass
        except Exception:
            pass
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
        payload = make_persistable_snapshot(snapshot)
        payload_json = _canonical_json(payload)
        envelope = {
            "store_schema_version": self._config.schema_version,
            "written_at_ms": int(time.time() * 1000),
            "payload_sha256": _sha256_hex(payload_json),
            "payload": payload,
        }
        tmp_path = self._config.path.with_name(
            f"{self._config.path.name}.tmp.{os.getpid()}.{os.urandom(4).hex()}"
        )
        try:
            if failpoint:
                failpoint("before_write")
            with tmp_path.open("w", encoding="utf-8") as handle:
                handle.write(_canonical_json(envelope))
                handle.flush()
                if self._config.fsync:
                    os.fsync(handle.fileno())
            if failpoint:
                failpoint("after_write_before_commit_or_replace")
            os.replace(tmp_path, self._config.path)
            if self._config.fsync:
                try:
                    dir_fd = os.open(self._config.path.parent, os.O_DIRECTORY)
                except Exception:
                    dir_fd = None
                if dir_fd is not None:
                    try:
                        os.fsync(dir_fd)
                    finally:
                        os.close(dir_fd)
            if failpoint:
                failpoint("after_commit_or_replace")
        except Exception as exc:
            try:
                if tmp_path.exists():
                    tmp_path.unlink()
            except Exception:
                pass
            raise StoreWriteError("json save failed") from exc

    def close(self) -> None:
        return None
