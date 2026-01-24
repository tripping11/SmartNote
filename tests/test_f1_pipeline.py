import hashlib
import threading
import time
from pathlib import Path

import pytest

from indexer.f1_pipeline import ScanConfig, scan_markdown_collect, preprocess_markdown


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def test_basic_correctness(tmp_path: Path) -> None:
    a = tmp_path / "a.md"
    b = tmp_path / "b.md"
    c = tmp_path / "c.txt"
    a.write_text("alpha", encoding="utf-8")
    b.write_text("beta", encoding="utf-8")
    c.write_text("ignore", encoding="utf-8")

    config = ScanConfig(roots=[tmp_path])
    docs, errors, stats = scan_markdown_collect(config)

    assert errors == []
    assert stats.discovered_files == 2
    assert stats.processed_ok == 2

    docs_by_rel = {doc.relpath: doc for doc in docs}
    assert set(docs_by_rel.keys()) == {"a.md", "b.md"}

    for rel, expected_text in {"a.md": "alpha", "b.md": "beta"}.items():
        doc = docs_by_rel[rel]
        path = (tmp_path / rel).resolve()
        assert doc.path == path
        assert doc.text == expected_text
        assert doc.sha256 == _sha256(path.read_bytes())
        stat = path.stat()
        assert doc.size == stat.st_size
        assert doc.mtime_ns == stat.st_mtime_ns


def test_exclude_dirs(tmp_path: Path) -> None:
    excluded = tmp_path / ".git"
    excluded.mkdir()
    (excluded / "ignored.md").write_text("skip", encoding="utf-8")
    (tmp_path / "normal.md").write_text("ok", encoding="utf-8")

    docs, errors, _stats = scan_markdown_collect(ScanConfig(roots=[tmp_path]))
    assert errors == []
    assert {doc.relpath for doc in docs} == {"normal.md"}


def test_io_stage_uses_multiple_threads(tmp_path: Path) -> None:
    for i in range(25):
        (tmp_path / f"f{i}.md").write_text(f"doc-{i}", encoding="utf-8")

    thread_names: set[str] = set()
    lock = threading.Lock()

    def read_file_fn(path: Path) -> bytes:
        time.sleep(0.02)
        with lock:
            thread_names.add(threading.current_thread().name)
        return path.read_bytes()

    config = ScanConfig(roots=[tmp_path], io_workers=4, cpu_workers=2)
    scan_markdown_collect(config, read_file_fn=read_file_fn)

    assert len(thread_names) >= 2


def test_cpu_stage_uses_multiple_threads(tmp_path: Path) -> None:
    for i in range(25):
        (tmp_path / f"f{i}.md").write_text(f"doc-{i}", encoding="utf-8")

    thread_names: set[str] = set()
    lock = threading.Lock()

    def preprocess_fn(text: str) -> str:
        time.sleep(0.02)
        with lock:
            thread_names.add(threading.current_thread().name)
        return text

    config = ScanConfig(roots=[tmp_path], io_workers=2, cpu_workers=4)
    scan_markdown_collect(config, preprocess_fn=preprocess_fn)

    assert len(thread_names) >= 2


def test_read_error_does_not_abort(tmp_path: Path) -> None:
    good = tmp_path / "good.md"
    good.write_text("ok", encoding="utf-8")
    bad = tmp_path / "bad.md"

    try:
        bad.symlink_to(tmp_path / "missing.md")
    except (OSError, NotImplementedError):
        pytest.skip("symlinks not supported on this platform")

    config = ScanConfig(roots=[tmp_path], follow_symlinks=True)
    docs, errors, stats = scan_markdown_collect(config)

    assert stats.processed_ok == 1
    assert any(err.stage == "read" and err.path == bad for err in errors)
    assert {doc.relpath for doc in docs} == {"good.md"}


def test_no_deadlock_under_backpressure(tmp_path: Path) -> None:
    for i in range(60):
        (tmp_path / f"f{i}.md").write_text("x" * 10, encoding="utf-8")

    cancel_event = threading.Event()

    def slow_preprocess(text: str) -> str:
        time.sleep(0.01)
        return text

    config = ScanConfig(
        roots=[tmp_path],
        queue_maxsize=1,
        io_workers=2,
        cpu_workers=2,
    )

    result_holder: dict[str, object] = {}

    def run_scan() -> None:
        result_holder["result"] = scan_markdown_collect(
            config,
            cancel_event=cancel_event,
            preprocess_fn=slow_preprocess,
        )

    thread = threading.Thread(target=run_scan)
    thread.start()
    thread.join(timeout=5)
    if thread.is_alive():
        cancel_event.set()
        thread.join(timeout=5)
        pytest.fail("scan did not finish under backpressure")


def test_preprocess_markdown_strips_bom() -> None:
    """Test that UTF-8 BOM is stripped."""
    text_with_bom = "\ufeff# Title\nContent"
    result = preprocess_markdown(text_with_bom)
    assert result == "# Title\nContent"


def test_preprocess_markdown_strips_yaml_frontmatter() -> None:
    """Test that YAML frontmatter is stripped."""
    text_with_frontmatter = """---
title: My Document
author: Test
---
# Actual Content
Body text here.
"""
    result = preprocess_markdown(text_with_frontmatter)
    assert result.startswith("# Actual Content")
    assert "title: My Document" not in result
    assert "---" not in result.strip()


def test_preprocess_markdown_preserves_text_without_frontmatter() -> None:
    """Test that text without frontmatter is unchanged."""
    text = "# Just Content\nNo frontmatter here."
    result = preprocess_markdown(text)
    assert result == text


def test_yaml_frontmatter_stripped_in_scan(tmp_path: Path) -> None:
    """Test that frontmatter is stripped during actual scanning."""
    doc = tmp_path / "doc.md"
    doc.write_text("""---
title: Test
---
# Real Content
Body
""", encoding="utf-8")

    config = ScanConfig(roots=[tmp_path])
    docs, errors, stats = scan_markdown_collect(config)

    assert errors == []
    assert len(docs) == 1
    assert docs[0].text.startswith("# Real Content")
    assert "title: Test" not in docs[0].text

