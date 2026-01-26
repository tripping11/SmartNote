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
