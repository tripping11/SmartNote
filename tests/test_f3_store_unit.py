from pathlib import Path
import json
import pytest

from indexer.f3_store import (
    JsonMetadataStore,
    SQLiteMetadataStore,
    StorageConfig,
    SchemaVersionMismatch,
    StoreWriteError,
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
