import pytest
from pathlib import Path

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
