from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Iterable, Optional, Sequence, Literal

import hashlib
import os
import queue
import threading
import time


ReadFileFn = Callable[[Path], bytes]
PreprocessFn = Callable[[str], str]
OnDocumentFn = Callable[["ProcessedMarkdown"], None]
OnErrorFn = Callable[["ScanError"], None]


def _default_io_workers() -> int:
    cpu = os.cpu_count() or 1
    return min(32, cpu * 4)


def _default_cpu_workers() -> int:
    return os.cpu_count() or 1


@dataclass
class ScanConfig:
    """Configuration for the F1 concurrent scan pipeline."""

    roots: Sequence[Path | str]
    include_exts: tuple[str, ...] = (".md", ".markdown", ".mdx")
    exclude_dirs: tuple[str, ...] = (
        ".git",
        "node_modules",
        ".venv",
        "dist",
        "build",
        ".idea",
        ".cache",
    )
    follow_symlinks: bool = False
    io_workers: int = field(default_factory=_default_io_workers)
    cpu_workers: int = field(default_factory=_default_cpu_workers)
    queue_maxsize: int = 256
    read_chunk_size: int = 1024 * 1024
    max_file_bytes: Optional[int] = None
    encoding: str = "utf-8"
    decode_errors: str = "replace"
    stable_order: bool = False


@dataclass(frozen=True)
class ProcessedMarkdown:
    path: Path
    relpath: str
    size: int
    mtime_ns: int
    sha256: str
    text: str


@dataclass(frozen=True)
class ScanError:
    path: Path
    stage: Literal["discover", "read", "process"]
    exc_type: str
    message: str


@dataclass
class ScanStats:
    discovered_files: int = 0
    processed_ok: int = 0
    skipped: int = 0
    failed: int = 0
    total_bytes_read: int = 0
    duration_ms: int = 0


_SENTINEL = object()


def _normalize_exts(exts: Iterable[str]) -> tuple[str, ...]:
    normalized = []
    for ext in exts:
        ext = ext.lower()
        if not ext.startswith("."):
            ext = "." + ext
        normalized.append(ext)
    return tuple(normalized)


def _normalize_roots(roots: Sequence[Path | str]) -> list[Path]:
    if not roots:
        raise ValueError("roots must not be empty")
    normalized: list[Path] = []
    for root in roots:
        path = Path(root).expanduser()
        if not path.exists():
            raise FileNotFoundError(f"root does not exist: {path}")
        if not path.is_dir():
            raise NotADirectoryError(f"root is not a directory: {path}")
        normalized.append(path.resolve())
    return normalized


def _read_file_default(path: Path, chunk_size: int) -> bytes:
    chunks: list[bytes] = []
    with path.open("rb") as handle:
        while True:
            data = handle.read(chunk_size)
            if not data:
                break
            chunks.append(data)
    return b"".join(chunks)


def _relpath_for(path: Path, roots: Sequence[Path]) -> str:
    for root in roots:
        try:
            rel = path.relative_to(root)
            return str(rel)
        except ValueError:
            continue
    return str(path)


def preprocess_markdown(text: str) -> str:
    """
    Default preprocessing for Markdown text:
    - Strip UTF-8 BOM if present
    - Strip YAML front matter (--- ... --- at file top)
    """
    # Strip UTF-8 BOM
    if text.startswith("\ufeff"):
        text = text[1:]

    # Strip YAML frontmatter
    if text.startswith("---\n") or text.startswith("---\r\n"):
        lines = text.splitlines(keepends=True)
        end_idx = None
        for i in range(1, len(lines)):
            stripped = lines[i].strip()
            if stripped == "---":
                end_idx = i
                break
        if end_idx is not None:
            text = "".join(lines[end_idx + 1:])

    return text


def _iter_markdown_files(
    root: Path,
    include_exts: set[str],
    exclude_dirs: set[str],
    follow_symlinks: bool,
    on_error: Callable[[Path, Exception], None],
    cancel_event: Optional[threading.Event],
) -> Iterable[Path]:
    def _onerror(exc: OSError) -> None:
        err_path = Path(exc.filename) if exc.filename else root
        on_error(err_path, exc)

    for dirpath, dirnames, filenames in os.walk(
        root, topdown=True, followlinks=follow_symlinks, onerror=_onerror
    ):
        if cancel_event is not None and cancel_event.is_set():
            return

        pruned: list[str] = []
        for name in dirnames:
            if name in exclude_dirs:
                continue
            if not follow_symlinks and (Path(dirpath) / name).is_symlink():
                continue
            pruned.append(name)
        dirnames[:] = pruned

        for filename in filenames:
            if cancel_event is not None and cancel_event.is_set():
                return
            path = Path(dirpath) / filename
            if not follow_symlinks and path.is_symlink():
                continue
            if path.suffix.lower() in include_exts:
                yield path


def _put_with_cancel(
    q: queue.Queue,
    item: object,
    cancel_event: Optional[threading.Event],
) -> bool:
    while True:
        if cancel_event is not None and cancel_event.is_set():
            return False
        try:
            q.put(item, timeout=0.1)
            return True
        except queue.Full:
            continue


def _get_with_cancel(
    q: queue.Queue,
    cancel_event: Optional[threading.Event],
) -> Optional[object]:
    while True:
        if cancel_event is not None and cancel_event.is_set():
            return None
        try:
            return q.get(timeout=0.1)
        except queue.Empty:
            continue


def scan_markdown_concurrently(
    config: ScanConfig,
    on_document: Optional[OnDocumentFn],
    on_error: Optional[OnErrorFn] = None,
    cancel_event: Optional[threading.Event] = None,
    read_file_fn: Optional[ReadFileFn] = None,
    preprocess_fn: Optional[PreprocessFn] = None,
) -> ScanStats:
    """
    Run a three-stage producer-consumer pipeline:
      Stage0 discovery -> path_queue
      Stage1 I/O workers -> blob_queue
      Stage2 CPU workers -> processed output

    Uses bounded queues for backpressure and sentinels for shutdown.
    """

    roots = _normalize_roots(config.roots)
    include_exts = set(_normalize_exts(config.include_exts))
    exclude_dirs = set(config.exclude_dirs)
    io_workers = max(1, int(config.io_workers))
    cpu_workers = max(1, int(config.cpu_workers))
    queue_maxsize = max(1, int(config.queue_maxsize))

    stats = ScanStats()
    stats_lock = threading.Lock()

    def record_error(path: Path, stage: Literal["discover", "read", "process"], exc: Exception) -> None:
        with stats_lock:
            stats.failed += 1
        if on_error is None:
            return
        try:
            on_error(
                ScanError(
                    path=path,
                    stage=stage,
                    exc_type=type(exc).__name__,
                    message=str(exc),
                )
            )
        except Exception:
            return

    buffer_results = config.stable_order and on_document is not None
    buffered_docs: list[ProcessedMarkdown] = []
    buffered_lock = threading.Lock()

    def emit_doc(doc: ProcessedMarkdown) -> None:
        if buffer_results:
            with buffered_lock:
                buffered_docs.append(doc)
            with stats_lock:
                stats.processed_ok += 1
            return
        if on_document is not None:
            try:
                on_document(doc)
            except Exception as exc:
                record_error(doc.path, "process", exc)
                return
        with stats_lock:
            stats.processed_ok += 1

    if read_file_fn is None:
        def read_file(path: Path) -> bytes:
            return _read_file_default(path, config.read_chunk_size)
    else:
        def read_file(path: Path) -> bytes:
            return read_file_fn(path)

    if preprocess_fn is None:
        def preprocess(text: str) -> str:
            return preprocess_markdown(text)
    else:
        def preprocess(text: str) -> str:
            return preprocess_fn(text)

    path_queue: queue.Queue = queue.Queue(maxsize=queue_maxsize)
    blob_queue: queue.Queue = queue.Queue(maxsize=queue_maxsize)

    def io_worker() -> None:
        while True:
            item = _get_with_cancel(path_queue, cancel_event)
            if item is None:
                return
            if item is _SENTINEL:
                return
            path = item
            try:
                stat = path.stat()
                if config.max_file_bytes is not None and stat.st_size > config.max_file_bytes:
                    with stats_lock:
                        stats.skipped += 1
                    continue
                raw = read_file(path)
                with stats_lock:
                    stats.total_bytes_read += len(raw)
                if not _put_with_cancel(blob_queue, (path, raw, stat), cancel_event):
                    return
            except Exception as exc:
                record_error(path, "read", exc)

    def cpu_worker() -> None:
        while True:
            item = _get_with_cancel(blob_queue, cancel_event)
            if item is None:
                return
            if item is _SENTINEL:
                return
            path, raw, stat = item
            try:
                digest = hashlib.sha256(raw).hexdigest()
                text = raw.decode(config.encoding, errors=config.decode_errors)
                text = preprocess(text)
                if not isinstance(text, str):
                    raise TypeError("preprocess_fn must return str")
                doc = ProcessedMarkdown(
                    path=path,
                    relpath=_relpath_for(path, roots),
                    size=stat.st_size,
                    mtime_ns=stat.st_mtime_ns,
                    sha256=digest,
                    text=text,
                )
                emit_doc(doc)
            except Exception as exc:
                record_error(path, "process", exc)

    io_threads = [
        threading.Thread(target=io_worker, name=f"io-worker-{i}")
        for i in range(io_workers)
    ]
    cpu_threads = [
        threading.Thread(target=cpu_worker, name=f"cpu-worker-{i}")
        for i in range(cpu_workers)
    ]

    start_time = time.perf_counter()
    for thread in cpu_threads:
        thread.start()
    for thread in io_threads:
        thread.start()

    try:
        for root in roots:
            for path in _iter_markdown_files(
                root=root,
                include_exts=include_exts,
                exclude_dirs=exclude_dirs,
                follow_symlinks=config.follow_symlinks,
                on_error=lambda err_path, exc: record_error(err_path, "discover", exc),
                cancel_event=cancel_event,
            ):
                if cancel_event is not None and cancel_event.is_set():
                    break
                if _put_with_cancel(path_queue, path, cancel_event):
                    with stats_lock:
                        stats.discovered_files += 1
    finally:
        for _ in range(io_workers):
            _put_with_cancel(path_queue, _SENTINEL, cancel_event)

    for thread in io_threads:
        thread.join()

    for _ in range(cpu_workers):
        _put_with_cancel(blob_queue, _SENTINEL, cancel_event)

    for thread in cpu_threads:
        thread.join()

    if buffer_results and on_document is not None:
        for doc in sorted(buffered_docs, key=lambda d: str(d.path)):
            try:
                on_document(doc)
            except Exception as exc:
                record_error(doc.path, "process", exc)

    stats.duration_ms = int((time.perf_counter() - start_time) * 1000)
    return stats


def scan_markdown_collect(
    config: ScanConfig,
    on_error: Optional[OnErrorFn] = None,
    cancel_event: Optional[threading.Event] = None,
    read_file_fn: Optional[ReadFileFn] = None,
    preprocess_fn: Optional[PreprocessFn] = None,
) -> tuple[list[ProcessedMarkdown], list[ScanError], ScanStats]:
    """Collect results and errors into lists for easier testing."""

    documents: list[ProcessedMarkdown] = []
    errors: list[ScanError] = []
    doc_lock = threading.Lock()
    err_lock = threading.Lock()

    def handle_doc(doc: ProcessedMarkdown) -> None:
        with doc_lock:
            documents.append(doc)

    def handle_err(err: ScanError) -> None:
        with err_lock:
            errors.append(err)
        if on_error is not None:
            on_error(err)

    stats = scan_markdown_concurrently(
        config=config,
        on_document=handle_doc,
        on_error=handle_err,
        cancel_event=cancel_event,
        read_file_fn=read_file_fn,
        preprocess_fn=preprocess_fn,
    )
    return documents, errors, stats
