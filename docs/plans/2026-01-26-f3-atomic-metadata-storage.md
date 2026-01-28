# F3 Atomic Metadata Storage Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** Implement F3 atomic metadata storage (SQLite single-blob + JSON atomic replace) with failpoints, snapshot sanitization, and comprehensive unit/integration tests.

**Architecture:** Add `src/indexer/f3_store.py` with `StorageConfig`, `MetadataStore` protocol, `SQLiteMetadataStore`, `JsonMetadataStore`, shared canonical JSON + checksum helpers, and `make_persistable_snapshot()` that strips `fingerprint.text` without mutating input. SQLite uses a single-row table with `BEGIN IMMEDIATE` and `ON CONFLICT DO UPDATE`; JSON uses atomic temp file + `os.replace`, fsync, and optional parent dir fsync. Both validate `store_schema_version` and `payload_sha256`, expose failpoints, and never import F1/F2.

**Tech Stack:** Python 3.11, sqlite3, json, pytest, pathlib, tempfile.

---

### Task 1: Add JSON backend unit tests (roundtrip + schema mismatch + sanitize)

**Files:**
- Create: `tests/test_f3_store_unit.py`

**Step 1: Write the failing tests**
```python
from pathlib import Path
import json
import pytest

from indexer.f3_store import (
    JsonMetadataStore,
    StorageConfig,
    SchemaVersionMismatch,
    make_persistable_snapshot,
)


def _snapshot_with_text() -> dict:
    return {
        "scan_id_counter": 1,
        "entries": {
            "a.md": {
                "doc_id": "a.md",
                "fingerprint": {
                    "doc_id": "a.md",
                    "sha256": "abc",
                    "size": 1,
                    "mtime_ns": 1,
                    "text": "should-strip",
                },
                "state": "CLEAN",
                "last_seen_scan_id": 1,
                "last_error": None,
                "updated_at_ns": 1,
            }
        },
    }


def test_u1_json_roundtrip_strips_text(tmp_path: Path) -> None:
    path = tmp_path / "registry.json"
    store = JsonMetadataStore(StorageConfig(backend="json", path=path))
    snapshot = _snapshot_with_text()

    store.save(make_persistable_snapshot(snapshot))
    loaded = store.load()

    assert loaded == make_persistable_snapshot(snapshot)
    assert "text" not in loaded["entries"]["a.md"]["fingerprint"]


def test_u2_json_schema_version_mismatch(tmp_path: Path) -> None:
    path = tmp_path / "registry.json"
    # write an incompatible envelope directly
    envelope = {
        "store_schema_version": 999,
        "written_at_ms": 0,
        "payload_sha256": "0" * 64,
        "payload": {},
    }
    path.write_text(json.dumps(envelope), encoding="utf-8")

    store = JsonMetadataStore(StorageConfig(backend="json", path=path))
    with pytest.raises(SchemaVersionMismatch):
        store.load()
```

**Step 2: Run tests to verify they fail**
Run: `pytest tests/test_f3_store_unit.py::test_u1_json_roundtrip_strips_text -q`
Expected: FAIL (module `indexer.f3_store` not found or class missing)

**Step 3: Write minimal implementation to pass**
```python
# src/indexer/f3_store.py (partial)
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
    def load(self) -> Optional[dict]: ...
    def save(self, snapshot: dict, failpoint: Optional[Callable[[str], None]] = None) -> None: ...
    def exists(self) -> bool: ...
    def close(self) -> None: ...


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
        # implemented in later tasks
        raise NotImplementedError

    def close(self) -> None:
        return None
```

**Step 4: Run tests to verify they still fail (save not implemented yet)**
Run: `pytest tests/test_f3_store_unit.py::test_u1_json_roundtrip_strips_text -q`
Expected: FAIL (NotImplementedError from save)

**Step 5: Commit**
```bash
git add tests/test_f3_store_unit.py src/indexer/f3_store.py
git commit -m "test: add json store unit tests and skeleton"
```

---

### Task 2: Implement JSON atomic save with failpoints

**Files:**
- Modify: `src/indexer/f3_store.py`
- Test: `tests/test_f3_store_unit.py`

**Step 1: Add failing atomicity + orphan tmp tests**
```python
from indexer.f3_store import StoreWriteError


def test_u3_json_atomic_fail_before_write(tmp_path: Path) -> None:
    path = tmp_path / "registry.json"
    store = JsonMetadataStore(StorageConfig(backend="json", path=path))
    old = {"scan_id_counter": 1, "entries": {}}
    store.save(old)

    def boom(stage: str) -> None:
        if stage == "before_write":
            raise RuntimeError("fail")

    with pytest.raises(StoreWriteError):
        store.save({"scan_id_counter": 2, "entries": {}}, failpoint=boom)
    assert store.load() == old


def test_u4_json_atomic_fail_after_write(tmp_path: Path) -> None:
    path = tmp_path / "registry.json"
    store = JsonMetadataStore(StorageConfig(backend="json", path=path))
    old = {"scan_id_counter": 1, "entries": {}}
    store.save(old)

    def boom(stage: str) -> None:
        if stage == "after_write_before_commit_or_replace":
            raise RuntimeError("fail")

    with pytest.raises(StoreWriteError):
        store.save({"scan_id_counter": 2, "entries": {}}, failpoint=boom)

    assert store.load() == old
    assert not list(tmp_path.glob("registry.json.tmp.*"))


def test_u5_json_orphan_tmp_ignored(tmp_path: Path) -> None:
    path = tmp_path / "registry.json"
    store = JsonMetadataStore(StorageConfig(backend="json", path=path))
    store.save({"scan_id_counter": 1, "entries": {}})
    (tmp_path / "registry.json.tmp.999.abc").write_text("partial", encoding="utf-8")

    assert store.load() == {"scan_id_counter": 1, "entries": {}}
```

**Step 2: Run tests to verify they fail**
Run: `pytest tests/test_f3_store_unit.py::test_u3_json_atomic_fail_before_write -q`
Expected: FAIL (save not implemented)

**Step 3: Implement JSON save (atomic replace + failpoints + cleanup)**
```python
class JsonMetadataStore:
    ...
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
        if failpoint:
            failpoint("before_write")
        try:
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

    def load(self) -> Optional[dict]:
        # optional cleanup of orphan tmp files (best effort)
        try:
            for tmp in self._config.path.parent.glob(f"{self._config.path.name}.tmp.*"):
                try:
                    tmp.unlink()
                except Exception:
                    pass
        except Exception:
            pass
        ...
```

**Step 4: Run tests to verify they pass**
Run: `pytest tests/test_f3_store_unit.py::test_u3_json_atomic_fail_before_write -q`
Expected: PASS

**Step 5: Commit**
```bash
git add tests/test_f3_store_unit.py src/indexer/f3_store.py
git commit -m "feat: add json atomic metadata store"
```

---

### Task 3: Add SQLite backend unit tests (roundtrip + schema mismatch)

**Files:**
- Modify: `tests/test_f3_store_unit.py`

**Step 1: Write failing tests**
```python
from indexer.f3_store import SQLiteMetadataStore


def test_u6_sqlite_roundtrip(tmp_path: Path) -> None:
    db_path = tmp_path / "registry.sqlite"
    store = SQLiteMetadataStore(StorageConfig(backend="sqlite", path=db_path))
    snapshot = {"scan_id_counter": 3, "entries": {"a.md": {"doc_id": "a.md"}}}

    store.save(snapshot)
    assert store.load() == snapshot


def test_u7_sqlite_schema_version_mismatch(tmp_path: Path) -> None:
    db_path = tmp_path / "registry.sqlite"
    store = SQLiteMetadataStore(StorageConfig(backend="sqlite", path=db_path))
    store.save({"scan_id_counter": 1, "entries": {}})

    import sqlite3
    with sqlite3.connect(db_path) as conn:
        conn.execute("UPDATE registry_snapshot SET store_schema_version = 999 WHERE id = 1")
        conn.commit()

    with pytest.raises(SchemaVersionMismatch):
        store.load()
```

**Step 2: Run tests to verify they fail**
Run: `pytest tests/test_f3_store_unit.py::test_u6_sqlite_roundtrip -q`
Expected: FAIL (SQLiteMetadataStore missing)

**Step 3: Implement minimal SQLite store (load/save + schema init)**
```python
import sqlite3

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
                row = conn.execute("SELECT 1 FROM registry_snapshot WHERE id = 1").fetchone()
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
                    "SELECT store_schema_version, payload_json, payload_sha256 FROM registry_snapshot WHERE id = 1"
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
        # implemented in next task
        raise NotImplementedError

    def close(self) -> None:
        return None
```

**Step 4: Run tests to verify they fail (save not implemented)**
Run: `pytest tests/test_f3_store_unit.py::test_u6_sqlite_roundtrip -q`
Expected: FAIL (NotImplementedError)

**Step 5: Commit**
```bash
git add tests/test_f3_store_unit.py src/indexer/f3_store.py
git commit -m "test: add sqlite store unit tests and skeleton"
```

---

### Task 4: Implement SQLite save with atomic transaction + failpoints

**Files:**
- Modify: `src/indexer/f3_store.py`
- Modify: `tests/test_f3_store_unit.py`

**Step 1: Add failing atomicity + overwrite tests**
```python

def test_u8_sqlite_atomic_fail_mid_transaction(tmp_path: Path) -> None:
    db_path = tmp_path / "registry.sqlite"
    store = SQLiteMetadataStore(StorageConfig(backend="sqlite", path=db_path))
    old = {"scan_id_counter": 1, "entries": {}}
    store.save(old)

    def boom(stage: str) -> None:
        if stage == "after_write_before_commit_or_replace":
            raise RuntimeError("fail")

    with pytest.raises(StoreWriteError):
        store.save({"scan_id_counter": 2, "entries": {}}, failpoint=boom)
    assert store.load() == old


def test_u9_save_overwrite_roundtrip(tmp_path: Path) -> None:
    db_path = tmp_path / "registry.sqlite"
    store = SQLiteMetadataStore(StorageConfig(backend="sqlite", path=db_path))
    s1 = {"scan_id_counter": 1, "entries": {"a": {"doc_id": "a"}}}
    s2 = {"scan_id_counter": 2, "entries": {"b": {"doc_id": "b"}}}
    store.save(s1)
    assert store.load() == s1
    store.save(s2)
    assert store.load() == s2
    store.save(s1)
    assert store.load() == s1
```

**Step 2: Run tests to verify they fail**
Run: `pytest tests/test_f3_store_unit.py::test_u8_sqlite_atomic_fail_mid_transaction -q`
Expected: FAIL (NotImplementedError)

**Step 3: Implement SQLite save**
```python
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
```

**Step 4: Run tests to verify they pass**
Run: `pytest tests/test_f3_store_unit.py::test_u8_sqlite_atomic_fail_mid_transaction -q`
Expected: PASS

**Step 5: Commit**
```bash
git add tests/test_f3_store_unit.py src/indexer/f3_store.py
git commit -m "feat: add sqlite atomic metadata store"
```

---

### Task 5: Add integration tests for F1+F2+F3 (both backends)

**Files:**
- Create: `tests/test_f1_f2_f3_integration.py`

**Step 1: Write failing integration tests**
```python
import hashlib
from pathlib import Path
import pytest

from indexer.f1_pipeline import ScanConfig, scan_markdown_concurrently
from indexer.f2_registry import Registry
from indexer.f3_store import JsonMetadataStore, SQLiteMetadataStore, StorageConfig


def _write_files(tmp_path: Path, count: int) -> None:
    for i in range(count):
        (tmp_path / f"doc{i}.md").write_text(f"content-{i}", encoding="utf-8")


def _run_pipeline(tmp_path: Path, registry: Registry) -> None:
    registry.begin_scan()
    scan_markdown_concurrently(ScanConfig(roots=[tmp_path], io_workers=2, cpu_workers=2), on_document=registry.ingest)
    registry.finalize_scan()


def _store_factory(tmp_path: Path, backend: str):
    if backend == "json":
        return JsonMetadataStore(StorageConfig(backend="json", path=tmp_path / "registry.json"))
    return SQLiteMetadataStore(StorageConfig(backend="sqlite", path=tmp_path / "registry.sqlite"))


@pytest.mark.parametrize("backend", ["json", "sqlite"])
def test_i1_full_scan_persist_and_reload(tmp_path: Path, backend: str) -> None:
    _write_files(tmp_path, 20)
    store = _store_factory(tmp_path, backend)

    registry = Registry()
    registry.begin_scan()
    scan_markdown_concurrently(ScanConfig(roots=[tmp_path], io_workers=2, cpu_workers=2), on_document=registry.ingest)
    delta = registry.finalize_scan()

    assert len(delta.new) == 20
    store.save(registry.snapshot())
    loaded = store.load()
    assert loaded is not None
    assert len(loaded["entries"]) == 20


@pytest.mark.parametrize("backend", ["json", "sqlite"])
def test_i2_second_scan_all_clean(tmp_path: Path, backend: str) -> None:
    _write_files(tmp_path, 20)
    store = _store_factory(tmp_path, backend)

    registry = Registry()
    _run_pipeline(tmp_path, registry)
    store.save(registry.snapshot())

    restored = Registry.from_snapshot(store.load() or {})
    restored.begin_scan()
    scan_markdown_concurrently(ScanConfig(roots=[tmp_path], io_workers=2, cpu_workers=2), on_document=restored.ingest)
    delta = restored.finalize_scan()

    assert delta.new == set()
    assert delta.dirty == set()
    assert len(delta.clean) == 20


@pytest.mark.parametrize("backend", ["json", "sqlite"])
def test_i3_modify_single_file_dirty(tmp_path: Path, backend: str) -> None:
    _write_files(tmp_path, 10)
    store = _store_factory(tmp_path, backend)

    registry = Registry()
    _run_pipeline(tmp_path, registry)
    store.save(registry.snapshot())

    (tmp_path / "doc0.md").write_text("updated", encoding="utf-8")

    restored = Registry.from_snapshot(store.load() or {})
    restored.begin_scan()
    scan_markdown_concurrently(ScanConfig(roots=[tmp_path], io_workers=2, cpu_workers=2), on_document=restored.ingest)
    delta = restored.finalize_scan()

    assert "doc0.md" in delta.dirty
    assert len(delta.clean) == 9


@pytest.mark.parametrize("backend", ["json", "sqlite"])
def test_i4_add_delete_mix(tmp_path: Path, backend: str) -> None:
    _write_files(tmp_path, 5)
    store = _store_factory(tmp_path, backend)

    registry = Registry()
    _run_pipeline(tmp_path, registry)
    store.save(registry.snapshot())

    (tmp_path / "doc0.md").unlink()
    (tmp_path / "new.md").write_text("fresh", encoding="utf-8")

    restored = Registry.from_snapshot(store.load() or {})
    restored.begin_scan()
    scan_markdown_concurrently(ScanConfig(roots=[tmp_path], io_workers=2, cpu_workers=2), on_document=restored.ingest)
    delta = restored.finalize_scan()

    assert "new.md" in delta.new
    assert "doc0.md" in delta.deleted


@pytest.mark.parametrize("backend", ["json", "sqlite"])
def test_i5_atomic_save_failure_does_not_corrupt(tmp_path: Path, backend: str) -> None:
    _write_files(tmp_path, 3)
    store = _store_factory(tmp_path, backend)

    registry = Registry()
    _run_pipeline(tmp_path, registry)
    store.save(registry.snapshot())
    old_snapshot = store.load()

    def boom(stage: str) -> None:
        if stage == "after_write_before_commit_or_replace":
            raise RuntimeError("fail")

    registry2 = Registry.from_snapshot(old_snapshot or {})
    _run_pipeline(tmp_path, registry2)

    with pytest.raises(Exception):
        store.save(registry2.snapshot(), failpoint=boom)

    assert store.load() == old_snapshot


@pytest.mark.parametrize("backend", ["json", "sqlite"])
def test_i6_low_coupling_and_fake_snapshot(tmp_path: Path, backend: str) -> None:
    store = _store_factory(tmp_path, backend)
    fake = {"scan_id_counter": 1, "entries": {"x.md": {"doc_id": "x.md"}}}
    store.save(fake)
    assert store.load() == fake

    source = (Path(__file__).resolve().parents[1] / "src" / "indexer" / "f3_store.py").read_text()
    assert "f1_pipeline" not in source
    assert "f2_registry" not in source
```

**Step 2: Run tests to verify they fail**
Run: `pytest tests/test_f1_f2_f3_integration.py::test_i1_full_scan_persist_and_reload -q`
Expected: FAIL (module missing or behavior not implemented)

**Step 3: Implement missing glue in f3_store (if any) to pass tests**
(Ensure `save()` sanitizes snapshot, `load()` returns dict, and failpoints raise `StoreWriteError` so test uses `pytest.raises(Exception)`.)

**Step 4: Run tests to verify they pass**
Run: `pytest tests/test_f1_f2_f3_integration.py -q`
Expected: PASS

**Step 5: Commit**
```bash
git add tests/test_f1_f2_f3_integration.py src/indexer/f3_store.py
git commit -m "test: add f1 f2 f3 integration coverage"
```

---

### Task 6: Final verification

**Files:**
- Verify: `tests/test_f3_store_unit.py`
- Verify: `tests/test_f1_f2_f3_integration.py`

**Step 1: Run full test suite**
Run: `pytest -q`
Expected: PASS (all tests)

**Step 2: Commit if any fixes were applied**
```bash
git status --short
# If changes exist:
# git add <files>
# git commit -m "fix: address review issues"
```
