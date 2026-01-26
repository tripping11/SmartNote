from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterable, Optional, Mapping, Literal

import hashlib
import threading
import time


State = Literal["CLEAN", "DIRTY", "DELETED", "ERROR"]


@dataclass(frozen=True)
class Fingerprint:
    doc_id: str
    sha256: str
    size: int
    mtime_ns: int
    text: Optional[str] = None


@dataclass
class RegistryEntry:
    doc_id: str
    fingerprint: Optional[Fingerprint]
    state: State
    last_seen_scan_id: int
    last_error: Optional[str] = None
    updated_at_ns: int = 0


@dataclass
class Delta:
    scan_id: int
    dirty: set[str] = field(default_factory=set)
    clean: set[str] = field(default_factory=set)
    deleted: set[str] = field(default_factory=set)
    failed: set[str] = field(default_factory=set)
    new: set[str] = field(default_factory=set)
    merkle_before: str = ""
    merkle_after: str = ""


def _normalize_doc_id(raw: Any) -> str:
    if isinstance(raw, Path):
        return raw.as_posix()
    return Path(str(raw)).as_posix()


def _get_field(event: Any, name: str) -> Any:
    if isinstance(event, Mapping):
        if name in event:
            return event[name]
        return None
    if hasattr(event, name):
        return getattr(event, name)
    return None


def _extract_doc_id(event: Any) -> Optional[str]:
    for key in ("rel_path", "relpath", "doc_id"):
        value = _get_field(event, key)
        if value is not None:
            return _normalize_doc_id(value)
    path_value = _get_field(event, "path")
    if path_value is not None:
        return _normalize_doc_id(path_value)
    return None


def _extract_error(event: Any) -> Optional[str]:
    error = _get_field(event, "error")
    if error is not None:
        return str(error)
    message = _get_field(event, "message")
    exc_type = _get_field(event, "exc_type")
    if message is not None:
        if exc_type:
            return f"{exc_type}: {message}"
        return str(message)
    return None


def _extract_required(event: Any, name: str) -> Any:
    value = _get_field(event, name)
    if value is None:
        raise ValueError(f"missing required field: {name}")
    return value


def _compute_merkle_root(items: Iterable[tuple[str, str]]) -> str:
    items = list(items)
    if not items:
        return hashlib.sha256(b"empty").hexdigest()

    leaves: list[bytes] = []
    for doc_id, sha_hex in sorted(items, key=lambda x: x[0]):
        leaf = hashlib.sha256(
            b"leaf\0" + doc_id.encode("utf-8") + b"\0" + bytes.fromhex(sha_hex)
        ).digest()
        leaves.append(leaf)

    while len(leaves) > 1:
        if len(leaves) % 2 == 1:
            leaves.append(leaves[-1])
        parents: list[bytes] = []
        for i in range(0, len(leaves), 2):
            parents.append(
                hashlib.sha256(b"node\0" + leaves[i] + leaves[i + 1]).digest()
            )
        leaves = parents
    return leaves[0].hex()


class Registry:
    """
    Incremental registry for markdown documents.

    begin_scan -> ingest (possibly concurrent) -> finalize_scan
    """

    def __init__(
        self,
        on_dirty: Optional[Callable[[Fingerprint], None]] = None,
        on_deleted: Optional[Callable[[str], None]] = None,
    ) -> None:
        self._entries: dict[str, RegistryEntry] = {}
        self._lock = threading.Lock()
        self._scan_id_counter = 0
        self._current_scan_id: Optional[int] = None
        self._delta: Optional[Delta] = None
        self._on_dirty = on_dirty
        self._on_deleted = on_deleted

    def begin_scan(self, scan_id: Optional[int] = None) -> int:
        with self._lock:
            if scan_id is None:
                self._scan_id_counter += 1
                scan_id = self._scan_id_counter
            else:
                if scan_id <= 0:
                    raise ValueError("scan_id must be positive")
                if scan_id > self._scan_id_counter:
                    self._scan_id_counter = scan_id

            self._current_scan_id = scan_id
            merkle_before = self._compute_active_merkle()
            self._delta = Delta(scan_id=scan_id, merkle_before=merkle_before)
            return scan_id

    def ingest(self, event: Any) -> None:
        scan_id = self._current_scan_id
        if scan_id is None:
            raise RuntimeError("begin_scan must be called before ingest")

        doc_id = _extract_doc_id(event)
        if doc_id is None:
            raise ValueError("event does not contain doc_id/relpath")

        error = _extract_error(event)
        if error is not None:
            self._ingest_error(doc_id, error, scan_id)
            return

        fingerprint = Fingerprint(
            doc_id=doc_id,
            sha256=_extract_required(event, "sha256"),
            size=int(_extract_required(event, "size")),
            mtime_ns=int(_extract_required(event, "mtime_ns")),
            text=_get_field(event, "text"),
        )

        dirty = False
        clean = False
        is_new = False
        now_ns = time.time_ns()

        with self._lock:
            delta = self._require_delta()
            entry = self._entries.get(doc_id)

            if entry is None or entry.state == "DELETED":
                is_new = True
                dirty = True
                delta.new.add(doc_id)
                delta.dirty.add(doc_id)
                entry = RegistryEntry(
                    doc_id=doc_id,
                    fingerprint=fingerprint,
                    state="DIRTY",
                    last_seen_scan_id=scan_id,
                    last_error=None,
                    updated_at_ns=now_ns,
                )
                self._entries[doc_id] = entry
            else:
                old_sha = entry.fingerprint.sha256 if entry.fingerprint else None
                if old_sha != fingerprint.sha256:
                    dirty = True
                    delta.dirty.add(doc_id)
                    entry.state = "DIRTY"
                else:
                    clean = True
                    delta.clean.add(doc_id)
                    entry.state = "CLEAN"
                entry.fingerprint = fingerprint
                entry.last_seen_scan_id = scan_id
                entry.last_error = None
                entry.updated_at_ns = now_ns

        if dirty or is_new:
            if self._on_dirty is not None:
                try:
                    self._on_dirty(fingerprint)
                except Exception:
                    return
        if clean:
            return

    def finalize_scan(self) -> Delta:
        if self._current_scan_id is None:
            raise RuntimeError("begin_scan must be called before finalize_scan")

        deleted_docs: list[str] = []
        delta: Delta

        with self._lock:
            scan_id = self._current_scan_id
            delta = self._require_delta()
            now_ns = time.time_ns()

            for doc_id, entry in self._entries.items():
                if entry.last_seen_scan_id != scan_id and entry.state != "DELETED":
                    entry.state = "DELETED"
                    entry.updated_at_ns = now_ns
                    delta.deleted.add(doc_id)
                    deleted_docs.append(doc_id)

            delta.merkle_after = self._compute_active_merkle()
            self._current_scan_id = None

        for doc_id in deleted_docs:
            if self._on_deleted is not None:
                try:
                    self._on_deleted(doc_id)
                except Exception:
                    continue
        return delta

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            data: dict[str, Any] = {
                "scan_id_counter": self._scan_id_counter,
                "entries": {},
            }
            for doc_id, entry in self._entries.items():
                fp = entry.fingerprint
                fp_data = None
                if fp is not None:
                    fp_data = {
                        "doc_id": fp.doc_id,
                        "sha256": fp.sha256,
                        "size": fp.size,
                        "mtime_ns": fp.mtime_ns,
                        "text": fp.text,
                    }
                data["entries"][doc_id] = {
                    "doc_id": entry.doc_id,
                    "fingerprint": fp_data,
                    "state": entry.state,
                    "last_seen_scan_id": entry.last_seen_scan_id,
                    "last_error": entry.last_error,
                    "updated_at_ns": entry.updated_at_ns,
                }
            return data

    @classmethod
    def from_snapshot(
        cls,
        data: Mapping[str, Any],
        on_dirty: Optional[Callable[[Fingerprint], None]] = None,
        on_deleted: Optional[Callable[[str], None]] = None,
    ) -> "Registry":
        registry = cls(on_dirty=on_dirty, on_deleted=on_deleted)
        registry._scan_id_counter = int(data.get("scan_id_counter", 0))
        entries = data.get("entries", {})
        for doc_id, payload in entries.items():
            fp_payload = payload.get("fingerprint")
            fingerprint = None
            if fp_payload:
                fingerprint = Fingerprint(
                    doc_id=fp_payload["doc_id"],
                    sha256=fp_payload["sha256"],
                    size=int(fp_payload["size"]),
                    mtime_ns=int(fp_payload["mtime_ns"]),
                    text=fp_payload.get("text"),
                )
            entry = RegistryEntry(
                doc_id=payload.get("doc_id", doc_id),
                fingerprint=fingerprint,
                state=payload.get("state", "CLEAN"),
                last_seen_scan_id=int(payload.get("last_seen_scan_id", 0)),
                last_error=payload.get("last_error"),
                updated_at_ns=int(payload.get("updated_at_ns", 0)),
            )
            registry._entries[doc_id] = entry
        return registry

    def to_dict(self) -> dict[str, Any]:
        return self.snapshot()

    def _ingest_error(self, doc_id: str, error: str, scan_id: int) -> None:
        now_ns = time.time_ns()
        with self._lock:
            delta = self._require_delta()
            entry = self._entries.get(doc_id)
            if entry is None:
                entry = RegistryEntry(
                    doc_id=doc_id,
                    fingerprint=None,
                    state="ERROR",
                    last_seen_scan_id=scan_id,
                    last_error=error,
                    updated_at_ns=now_ns,
                )
                self._entries[doc_id] = entry
            else:
                entry.state = "ERROR"
                entry.last_seen_scan_id = scan_id
                entry.last_error = error
                entry.updated_at_ns = now_ns
            delta.failed.add(doc_id)

    def _require_delta(self) -> Delta:
        if self._delta is None:
            raise RuntimeError("begin_scan must be called before ingest/finalize")
        return self._delta

    def _compute_active_merkle(self) -> str:
        items: list[tuple[str, str]] = []
        for doc_id, entry in self._entries.items():
            if entry.state == "DELETED":
                continue
            if entry.fingerprint is None:
                continue
            items.append((doc_id, entry.fingerprint.sha256))
        return _compute_merkle_root(items)
