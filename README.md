# SmartNote

Cloud-Edge Collaborative Knowledge Agent (early modules).

## Module F1: Concurrent Markdown Scan

The F1 pipeline discovers Markdown files, reads bytes in an I/O thread pool, and hashes/decodes in a CPU thread pool. It emits `ProcessedMarkdown` records suitable for downstream modules.

Minimal usage:

```python
from indexer import ScanConfig, scan_markdown_collect

config = ScanConfig(roots=["/path/to/notes"])
docs, errors, stats = scan_markdown_collect(config)
```

## Module F2: Incremental Registry

F2 keeps a registry of file fingerprints to detect changes between scan sessions. A typical lifecycle is:

```python
from indexer import Registry, ScanConfig, scan_markdown_concurrently

registry = Registry()
registry.begin_scan()
scan_markdown_concurrently(ScanConfig(roots=["/path/to/notes"]), on_document=registry.ingest)
delta = registry.finalize_scan()
```

`delta` reports new/dirty/clean/deleted/failed sets and a Merkle root for consistency checks.

## Tests

```bash
pytest -q
```
