import hashlib
from pathlib import Path

from indexer.f1_pipeline import ProcessedMarkdown, ScanConfig, scan_markdown_concurrently
from indexer.f2_registry import Registry


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _write_files(tmp_path: Path, count: int) -> list[str]:
    names = []
    for i in range(count):
        name = f"doc{i}.md"
        (tmp_path / name).write_text(f"content-{i}", encoding="utf-8")
        names.append(name)
    return names


def test_i1_initial_scan_all_dirty(tmp_path: Path) -> None:
    _write_files(tmp_path, 20)
    registry = Registry()
    registry.begin_scan()

    config = ScanConfig(roots=[tmp_path], io_workers=2, cpu_workers=2)
    scan_markdown_concurrently(config, on_document=registry.ingest)
    delta = registry.finalize_scan()

    assert len(delta.new) == 20
    assert len(delta.dirty) == 20
    assert delta.clean == set()
    assert delta.failed == set()


def test_i2_second_scan_all_clean(tmp_path: Path) -> None:
    _write_files(tmp_path, 20)
    registry = Registry()

    registry.begin_scan()
    scan_markdown_concurrently(ScanConfig(roots=[tmp_path], io_workers=2, cpu_workers=2), on_document=registry.ingest)
    registry.finalize_scan()

    registry.begin_scan()
    scan_markdown_concurrently(ScanConfig(roots=[tmp_path], io_workers=2, cpu_workers=2), on_document=registry.ingest)
    delta = registry.finalize_scan()

    assert delta.new == set()
    assert delta.dirty == set()
    assert delta.deleted == set()
    assert delta.failed == set()
    assert len(delta.clean) == 20


def test_i3_modify_add_delete(tmp_path: Path) -> None:
    names = _write_files(tmp_path, 10)
    registry = Registry()

    registry.begin_scan()
    scan_markdown_concurrently(ScanConfig(roots=[tmp_path], io_workers=2, cpu_workers=2), on_document=registry.ingest)
    registry.finalize_scan()

    modified = names[0]
    deleted = names[1]
    added = "new.md"

    (tmp_path / modified).write_text("updated", encoding="utf-8")
    (tmp_path / deleted).unlink()
    (tmp_path / added).write_text("fresh", encoding="utf-8")

    registry.begin_scan()
    scan_markdown_concurrently(ScanConfig(roots=[tmp_path], io_workers=2, cpu_workers=2), on_document=registry.ingest)
    delta = registry.finalize_scan()

    assert {modified, added}.issubset(delta.dirty)
    assert added in delta.new
    assert deleted in delta.deleted
    assert len(delta.clean) == 8


def test_i4_concurrent_sink_is_safe(tmp_path: Path) -> None:
    _write_files(tmp_path, 200)
    registry = Registry()
    registry.begin_scan()

    config = ScanConfig(roots=[tmp_path], io_workers=4, cpu_workers=4, queue_maxsize=8)
    scan_markdown_concurrently(config, on_document=registry.ingest)
    delta = registry.finalize_scan()

    assert len(delta.new) == 200
    assert len(delta.dirty) == 200
    assert delta.failed == set()


def test_i5_low_coupling_and_duck_typing(tmp_path: Path) -> None:
    source = (Path(__file__).resolve().parents[1] / "src" / "indexer" / "f2_registry.py").read_text()
    assert "f1_pipeline" not in source

    class FakeDoc:
        def __init__(self, rel_path: str, sha256: str, size: int, mtime_ns: int, text: str = ""):
            self.rel_path = rel_path
            self.sha256 = sha256
            self.size = size
            self.mtime_ns = mtime_ns
            self.text = text

    registry = Registry()
    registry.begin_scan()
    registry.ingest(FakeDoc("fake.md", _sha256_bytes(b"fake"), 4, 1, "fake"))
    delta = registry.finalize_scan()
    assert "fake.md" in delta.new

    path = tmp_path / "real.md"
    path.write_text("real", encoding="utf-8")
    stat = path.stat()
    real = ProcessedMarkdown(
        path=path,
        relpath="real.md",
        size=stat.st_size,
        mtime_ns=stat.st_mtime_ns,
        sha256=_sha256_bytes(path.read_bytes()),
        text="real",
    )
    registry.begin_scan()
    registry.ingest(real)
    delta = registry.finalize_scan()
    assert "real.md" in delta.new
