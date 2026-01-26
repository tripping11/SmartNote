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


def test_u10_json_exists_before_and_after_save(tmp_path: Path) -> None:
    """Test exists() returns correct value before and after save."""
    path = tmp_path / "registry.json"
    store = JsonMetadataStore(StorageConfig(backend="json", path=path))
    
    assert not store.exists()
    store.save({"scan_id_counter": 1, "entries": {}})
    assert store.exists()


def test_u11_sqlite_exists_before_and_after_save(tmp_path: Path) -> None:
    """Test exists() returns correct value before and after save."""
    db_path = tmp_path / "registry.sqlite"
    store = SQLiteMetadataStore(StorageConfig(backend="sqlite", path=db_path))
    
    assert not store.exists()
    store.save({"scan_id_counter": 1, "entries": {}})
    assert store.exists()


def test_u12_json_load_nonexistent_returns_none(tmp_path: Path) -> None:
    """Test load() returns None for nonexistent file."""
    path = tmp_path / "missing.json"
    store = JsonMetadataStore(StorageConfig(backend="json", path=path))
    assert store.load() is None


def test_u13_sqlite_load_nonexistent_returns_none(tmp_path: Path) -> None:
    """Test load() returns None for nonexistent database."""
    db_path = tmp_path / "missing.sqlite"
    store = SQLiteMetadataStore(StorageConfig(backend="sqlite", path=db_path))
    assert store.load() is None


def test_u14_json_checksum_mismatch(tmp_path: Path) -> None:
    """Test that corrupted payload checksum raises StoreLoadError."""
    from indexer.f3_store import StoreLoadError
    
    path = tmp_path / "registry.json"
    # Write valid envelope but with wrong checksum
    envelope = {
        "store_schema_version": 1,
        "written_at_ms": 0,
        "payload_sha256": "a" * 64,  # wrong checksum
        "payload": {"scan_id_counter": 1, "entries": {}},
    }
    path.write_text(json.dumps(envelope), encoding="utf-8")
    
    store = JsonMetadataStore(StorageConfig(backend="json", path=path))
    with pytest.raises(StoreLoadError, match="checksum"):
        store.load()


def test_u15_sqlite_checksum_mismatch(tmp_path: Path) -> None:
    """Test that corrupted payload checksum raises StoreLoadError."""
    from indexer.f3_store import StoreLoadError
    import sqlite3
    
    db_path = tmp_path / "registry.sqlite"
    store = SQLiteMetadataStore(StorageConfig(backend="sqlite", path=db_path))
    store.save({"scan_id_counter": 1, "entries": {}})
    
    # Corrupt the checksum
    with sqlite3.connect(db_path) as conn:
        conn.execute("UPDATE registry_snapshot SET payload_sha256 = 'b' || substr(payload_sha256, 2) WHERE id = 1")
        conn.commit()
    
    with pytest.raises(StoreLoadError, match="checksum"):
        store.load()


def test_u16_close_is_safe(tmp_path: Path) -> None:
    """Test that close() can be called safely."""
    json_store = JsonMetadataStore(StorageConfig(backend="json", path=tmp_path / "reg.json"))
    sqlite_store = SQLiteMetadataStore(StorageConfig(backend="sqlite", path=tmp_path / "reg.sqlite"))
    
    # close() should be safe to call even before save
    json_store.close()
    sqlite_store.close()
    
    # Should also work after save
    json_store.save({"scan_id_counter": 1, "entries": {}})
    sqlite_store.save({"scan_id_counter": 1, "entries": {}})
    json_store.close()
    sqlite_store.close()


def test_u17_sqlite_strips_text_like_json(tmp_path: Path) -> None:
    """Test that SQLite store also strips text field from fingerprints."""
    db_path = tmp_path / "registry.sqlite"
    store = SQLiteMetadataStore(StorageConfig(backend="sqlite", path=db_path))
    snapshot = _snapshot_with_text()
    
    store.save(snapshot)
    loaded = store.load()
    
    # text field should be stripped
    assert "text" not in loaded["entries"]["a.md"]["fingerprint"]


def test_u18_sqlite_atomic_fail_before_write(tmp_path: Path) -> None:
    """Test SQLite atomicity when failing before write."""
    db_path = tmp_path / "registry.sqlite"
    store = SQLiteMetadataStore(StorageConfig(backend="sqlite", path=db_path))
    old = {"scan_id_counter": 1, "entries": {}}
    store.save(old)

    def boom(stage: str) -> None:
        if stage == "before_write":
            raise RuntimeError("fail")

    with pytest.raises(StoreWriteError):
        store.save({"scan_id_counter": 2, "entries": {}}, failpoint=boom)
    assert store.load() == old
