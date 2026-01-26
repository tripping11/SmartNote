from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Optional, Protocol

import hashlib
import json
import os
import time
import sqlite3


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


_SQLITE_DDL = """
CREATE TABLE IF NOT EXISTS registry_snapshot (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    store_schema_version INTEGER NOT NULL,
    written_at_ms INTEGER NOT NULL,
    payload_json TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL CHECK (length(payload_sha256) = 64),
    payload_scan_id INTEGER,
    payload_merkle_root TEXT
);
"""


class SQLiteMetadataStore:
    def __init__(self, config: StorageConfig) -> None:
        self._config = config

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self._config.path)
        conn.execute("PRAGMA busy_timeout = 2000")
        if self._config.sqlite_journal_mode:
            conn.execute(f"PRAGMA journal_mode={self._config.sqlite_journal_mode}")
        if self._config.sqlite_synchronous:
            conn.execute(f"PRAGMA synchronous={self._config.sqlite_synchronous}")
        return conn

    def exists(self) -> bool:
        if not self._config.path.exists():
            return False
        try:
            with self._connect() as conn:
                row = conn.execute(
                    "SELECT 1 FROM registry_snapshot WHERE id = 1"
                ).fetchone()
                return row is not None
        except Exception:
            return False

    def load(self) -> Optional[dict]:
        if not self._config.path.exists():
            return None
        try:
            with self._connect() as conn:
                conn.execute(_SQLITE_DDL)
                row = conn.execute(
                    "SELECT store_schema_version, payload_json, payload_sha256 "
                    "FROM registry_snapshot WHERE id = 1"
                ).fetchone()
                if row is None:
                    return None
                store_version, payload_json, payload_sha = row
        except Exception as exc:
            raise StoreLoadError("sqlite load failed") from exc
        if store_version != self._config.schema_version:
            raise SchemaVersionMismatch("store schema version mismatch")
        payload_sha_calc = _sha256_hex(payload_json)
        if payload_sha_calc != payload_sha:
            raise StoreLoadError("payload checksum mismatch")
        try:
            return json.loads(payload_json)
        except Exception as exc:
            raise StoreLoadError("payload json decode failed") from exc

    def save(self, snapshot: dict, failpoint: Optional[Callable[[str], None]] = None) -> None:
        payload = make_persistable_snapshot(snapshot)
        payload_json = _canonical_json(payload)
        payload_sha = _sha256_hex(payload_json)
        written_at = int(time.time() * 1000)
        try:
            with self._connect() as conn:
                conn.execute(_SQLITE_DDL)
                conn.execute("BEGIN IMMEDIATE")
                if failpoint:
                    failpoint("before_write")
                conn.execute(
                    """
                    INSERT INTO registry_snapshot
                    (id, store_schema_version, written_at_ms, payload_json, payload_sha256, payload_scan_id, payload_merkle_root)
                    VALUES (1, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(id) DO UPDATE SET
                      store_schema_version = excluded.store_schema_version,
                      written_at_ms        = excluded.written_at_ms,
                      payload_json         = excluded.payload_json,
                      payload_sha256       = excluded.payload_sha256,
                      payload_scan_id      = excluded.payload_scan_id,
                      payload_merkle_root  = excluded.payload_merkle_root
                    """,
                    (
                        self._config.schema_version,
                        written_at,
                        payload_json,
                        payload_sha,
                        payload.get("scan_id_counter"),
                        payload.get("merkle_root"),
                    ),
                )
                if failpoint:
                    failpoint("after_write_before_commit_or_replace")
                conn.execute("COMMIT")
                if failpoint:
                    failpoint("after_commit_or_replace")
        except Exception as exc:
            try:
                with self._connect() as conn:
                    conn.execute("ROLLBACK")
            except Exception:
                pass
            raise StoreWriteError("sqlite save failed") from exc

    def close(self) -> None:
        return None
