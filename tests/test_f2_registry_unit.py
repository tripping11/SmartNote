import hashlib
import random
import threading
from types import SimpleNamespace

from indexer.f2_registry import Registry


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _event(doc_id: str, sha: str, size: int = 1, mtime_ns: int = 1, text: str = ""):
    return SimpleNamespace(relpath=doc_id, sha256=sha, size=size, mtime_ns=mtime_ns, text=text)


def test_u1_initial_scan_all_new_dirty():
    registry = Registry()
    registry.begin_scan()
    events = [
        _event("a.md", _sha256("a")),
        _event("b.md", _sha256("b")),
        _event("c.md", _sha256("c")),
    ]
    for ev in events:
        registry.ingest(ev)
    delta = registry.finalize_scan()

    assert delta.new == {"a.md", "b.md", "c.md"}
    assert delta.dirty == {"a.md", "b.md", "c.md"}
    assert delta.clean == set()
    assert delta.deleted == set()
    assert delta.failed == set()
    assert delta.merkle_after != delta.merkle_before


def test_u2_second_scan_all_clean():
    registry = Registry()
    registry.begin_scan()
    events = [
        _event("a.md", _sha256("a")),
        _event("b.md", _sha256("b")),
        _event("c.md", _sha256("c")),
    ]
    for ev in events:
        registry.ingest(ev)
    delta1 = registry.finalize_scan()

    registry.begin_scan()
    for ev in events:
        registry.ingest(ev)
    delta2 = registry.finalize_scan()

    assert delta2.new == set()
    assert delta2.dirty == set()
    assert delta2.deleted == set()
    assert delta2.failed == set()
    assert delta2.clean == {"a.md", "b.md", "c.md"}
    assert delta2.merkle_before == delta1.merkle_after


def test_u3_modify_single_file_dirty():
    registry = Registry()
    registry.begin_scan()
    base = [
        _event("a.md", _sha256("a")),
        _event("b.md", _sha256("b")),
        _event("c.md", _sha256("c")),
    ]
    for ev in base:
        registry.ingest(ev)
    registry.finalize_scan()

    registry.begin_scan()
    updated = [
        _event("a.md", _sha256("a")),
        _event("b.md", _sha256("b2")),
        _event("c.md", _sha256("c")),
    ]
    for ev in updated:
        registry.ingest(ev)
    delta = registry.finalize_scan()

    assert delta.dirty == {"b.md"}
    assert delta.clean == {"a.md", "c.md"}
    assert delta.merkle_after != delta.merkle_before


def test_u4_missing_file_deleted():
    registry = Registry()
    registry.begin_scan()
    base = [
        _event("a.md", _sha256("a")),
        _event("b.md", _sha256("b")),
        _event("c.md", _sha256("c")),
    ]
    for ev in base:
        registry.ingest(ev)
    registry.finalize_scan()

    registry.begin_scan()
    for ev in base[:2]:
        registry.ingest(ev)
    delta = registry.finalize_scan()

    assert delta.deleted == {"c.md"}
    assert delta.new == set()
    assert delta.dirty == set()


def test_u5_deleted_then_reappears_as_new():
    registry = Registry()
    registry.begin_scan()
    base = [
        _event("a.md", _sha256("a")),
        _event("b.md", _sha256("b")),
        _event("c.md", _sha256("c")),
    ]
    for ev in base:
        registry.ingest(ev)
    registry.finalize_scan()

    registry.begin_scan()
    for ev in base[:2]:
        registry.ingest(ev)
    registry.finalize_scan()

    registry.begin_scan()
    for ev in base:
        registry.ingest(ev)
    delta = registry.finalize_scan()

    assert "c.md" in delta.new
    assert "c.md" in delta.dirty


def test_u6_ingest_order_independent():
    events = [
        _event("a.md", _sha256("a")),
        _event("b.md", _sha256("b")),
        _event("c.md", _sha256("c")),
        _event("d.md", _sha256("d")),
    ]

    registry1 = Registry()
    registry1.begin_scan()
    for ev in events:
        registry1.ingest(ev)
    delta1 = registry1.finalize_scan()

    registry2 = Registry()
    registry2.begin_scan()
    shuffled = events[:]
    random.Random(0).shuffle(shuffled)
    for ev in shuffled:
        registry2.ingest(ev)
    delta2 = registry2.finalize_scan()

    assert delta1.merkle_after == delta2.merkle_after
    assert delta1.new == delta2.new
    assert delta1.dirty == delta2.dirty
    assert delta1.clean == delta2.clean
    assert delta1.deleted == delta2.deleted


def test_u7_failure_does_not_overwrite_fingerprint():
    registry = Registry()
    registry.begin_scan()
    registry.ingest(_event("a.md", _sha256("a")))
    registry.finalize_scan()

    registry.begin_scan()
    registry.ingest(SimpleNamespace(relpath="a.md", error="read failed"))
    delta = registry.finalize_scan()

    assert delta.failed == {"a.md"}
    snapshot = registry.snapshot()
    assert snapshot["entries"]["a.md"]["fingerprint"]["sha256"] == _sha256("a")
    assert snapshot["entries"]["a.md"]["state"] == "ERROR"


def test_u8_ingest_thread_safe():
    registry = Registry()
    registry.begin_scan()
    events = [_event(f"{i}.md", _sha256(str(i))) for i in range(200)]

    exceptions: list[Exception] = []
    lock = threading.Lock()

    def worker(batch):
        try:
            for ev in batch:
                registry.ingest(ev)
        except Exception as exc:
            with lock:
                exceptions.append(exc)

    threads = []
    chunk = 25
    for i in range(0, len(events), chunk):
        t = threading.Thread(target=worker, args=(events[i : i + chunk],))
        threads.append(t)
        t.start()

    for t in threads:
        t.join()

    assert exceptions == []
    delta = registry.finalize_scan()
    assert len(delta.new) == 200
    assert len(delta.dirty) == 200
