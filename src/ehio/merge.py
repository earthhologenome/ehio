"""Merge finished preprocessings by concatenating their gzip read streams."""

from __future__ import annotations

import gzip
import re
import shutil
import sys
import urllib.request
from collections.abc import Callable
from pathlib import Path
from urllib.parse import urlparse

from ehio import __version__, mirror
from ehio import config as cfg
from ehio.urls import DownloadError


_CODE = re.compile(r"[A-Za-z0-9_-]+\Z")
_SPACE_MARGIN = 64 * 1024 * 1024


def _valid_code(code: object, label: str) -> str:
    value = str(code or "")
    if not _CODE.fullmatch(value):
        raise ValueError(f"invalid {label} code {value!r}; use only letters, digits, _ or -")
    return value


def _source_size(url: str) -> int | None:
    """Use a local file size or remote Content-Length when the server offers it."""
    parsed = urlparse(url)
    if parsed.scheme == "file":
        return Path(urllib.request.url2pathname(parsed.path)).stat().st_size
    try:
        request = urllib.request.Request(url, method="HEAD")
        with urllib.request.urlopen(request, timeout=20) as response:
            length = response.headers.get("Content-Length")
            return int(length) if length and length.isdecimal() else None
    except (OSError, ValueError):
        return None


def _check_space(url: str, dest: Path) -> None:
    needed = (_source_size(url) or 0) + _SPACE_MARGIN
    if shutil.disk_usage(dest.parent).free < needed:
        raise OSError(f"insufficient free disk space before download (need {needed} bytes)")


def _count_fastq(path: Path) -> int:
    """Validate every gzip member and FASTQ record in one streaming pass."""
    if not path.is_file() or path.stat().st_size == 0:
        raise ValueError("empty read file")
    reads = 0
    with gzip.open(path, "rb") as handle:
        for header in handle:
            sequence = next(handle, None)
            plus = next(handle, None)
            quality = next(handle, None)
            if (sequence is None or plus is None or quality is None
                    or not header.startswith(b"@") or not plus.startswith(b"+")
                    or len(sequence.rstrip(b"\r\n")) != len(quality.rstrip(b"\r\n"))):
                raise ValueError("invalid or incomplete FASTQ record")
            reads += 1
    return reads


def _fetch_source(
    url: str, dest: Path, code: str, mate: int,
    download: Callable[[str, Path], Path],
) -> tuple[Path, int]:
    label = f"source {code} R{mate}"
    if dest.is_symlink():
        raise ValueError(f"{label}: cached path is a symlink")
    if dest.is_dir():
        raise ValueError(f"{label}: cached path is a directory")
    for attempt in range(2):
        if not dest.exists():
            try:
                _check_space(url, dest)
                download(url, dest)
            except DownloadError as exc:
                dest.unlink(missing_ok=True)
                if attempt == 0:
                    continue
                raise ValueError(f"{label}: download failed after retry: {exc}") from exc
            except Exception as exc:
                dest.unlink(missing_ok=True)
                raise ValueError(f"{label}: download failed: {exc}") from exc
        try:
            return dest, _count_fastq(dest)
        except (OSError, EOFError, ValueError) as exc:
            dest.unlink(missing_ok=True)
            if attempt == 1:
                raise ValueError(f"{label}: invalid gzip/FASTQ after retry: {exc}") from exc
    raise AssertionError("unreachable")


def _merge_one(
    entry: dict, batch_code: str, local_root: Path,
    download: Callable[[str, Path], Path],
    upload: Callable[[list[Path]], object],
    write: Callable[[list, str], object],
) -> None:
    code = _valid_code(entry.get("code"), "merged preprocessing")
    sources = sorted(entry.get("sources") or [], key=lambda source: str(source.get("code") or ""))
    if not sources:
        raise ValueError("no source preprocessings")
    for source in sources:
        _valid_code(source.get("code"), "source preprocessing")

    merger_dir = local_root / code
    if merger_dir.is_symlink() or merger_dir.resolve().parent != local_root.resolve():
        raise ValueError(f"unsafe merger path for {code!r}")
    source_dir = merger_dir / "sources"
    if source_dir.is_symlink():
        raise ValueError(f"unsafe sources path for {code!r}")
    outputs = [merger_dir / f"{code}_M_{mate}.fq.gz" for mate in (1, 2)]
    if any(output.is_symlink() for output in outputs):
        raise ValueError(f"unsafe output path for {code!r}")
    source_dir.mkdir(parents=True, exist_ok=True)
    validated: set[Path] = set()
    success = False
    try:
        for source in sources:
            for mate, field in ((1, "forward_url"), (2, "reverse_url")):
                if not source.get(field):
                    raise ValueError(f"source {source['code']} R{mate}: missing {field}")
        paths: list[list[Path]] = [[], []]
        totals = [0, 0]
        for source in sources:
            source_code = str(source["code"])
            counts = []
            for mate, field in ((1, "forward_url"), (2, "reverse_url")):
                dest = source_dir / f"{source_code}_M_{mate}.fq.gz"
                path, count = _fetch_source(str(source[field]), dest, source_code, mate, download)
                validated.add(path)
                paths[mate - 1].append(path)
                counts.append(count)
            if counts[0] != counts[1]:
                raise ValueError(f"source {source_code} R1/R2 read count mismatch "
                                 f"({counts[0]} and {counts[1]})")
            totals[0] += counts[0]
            totals[1] += counts[1]

        needed = sum(path.stat().st_size for mate_paths in paths for path in mate_paths)
        if shutil.disk_usage(merger_dir).free < needed + _SPACE_MARGIN:
            raise OSError(f"insufficient free disk space to concatenate {needed} bytes")

        for output, inputs in zip(outputs, paths):
            with output.open("wb") as target:
                for source_path in inputs:
                    with source_path.open("rb") as source_file:
                        shutil.copyfileobj(source_file, target, length=1024 * 1024)
            expected_bytes = sum(path.stat().st_size for path in inputs)
            if output.stat().st_size != expected_bytes:
                raise OSError(f"{output.name}: concatenation was incomplete")
        if totals[0] != totals[1]:
            raise ValueError(f"merged R1/R2 read count mismatch ({totals[0]} and {totals[1]})")

        upload(outputs)
        write([mirror.preprocessing_merge(code, batch_code, sources)], f"Merged preprocessing '{code}'")
        entry["forward_url"] = mirror.erda_url("PPR", batch_code, outputs[0].name)
        entry["reverse_url"] = mirror.erda_url("PPR", batch_code, outputs[1].name)
        success = True
    finally:
        for output in outputs:
            output.unlink(missing_ok=True)
        for path in source_dir.iterdir():
            if path.is_file() or path.is_symlink():
                if success or path not in validated:
                    path.unlink()
        if success or not any(source_dir.iterdir()):
            if merger_dir.resolve().parent != local_root.resolve():
                raise ValueError(f"unsafe cleanup path for {code!r}")
            shutil.rmtree(merger_dir)


def run_batch(
    entries: list[dict], batch_code: str, local_root: Path, *,
    download: Callable[[str, Path], Path],
    upload: Callable[[list[Path]], object],
    write: Callable[[list, str], object],
    rerun: bool = False,
    dry_run: bool = False,
) -> int:
    """Process each merger independently and return nonzero for an incomplete batch."""
    if dry_run:
        for entry in entries:
            sources = sorted(entry.get("sources") or [], key=lambda source: str(source.get("code") or ""))
            missing = sum(not source.get(field) for source in sources
                          for field in ("forward_url", "reverse_url"))
            codes = ", ".join(str(source.get("code") or "(unknown)") for source in sources)
            print(f"{entry.get('code') or '(unknown)'}: sources {codes}; {missing} missing URL(s)")
        return 0

    failed = 0
    for entry in entries:
        code = str(entry.get("code") or "(unknown)")
        try:
            _valid_code(entry.get("code"), "merged preprocessing")
            for source in entry.get("sources") or []:
                _valid_code(source.get("code"), "source preprocessing")
            already_merged = (str(entry.get("forward_url") or "").endswith(f"{code}_M_1.fq.gz")
                              and str(entry.get("reverse_url") or "").endswith(f"{code}_M_2.fq.gz"))
            if not rerun and already_merged:
                print(f"{code}: already merged; skipping")
                continue
            _merge_one(entry, batch_code, local_root, download, upload, write)
            print(f"{code}: merged {len(entry.get('sources') or [])} source(s)")
        except Exception as exc:
            failed += 1
            print(f"Error: {code}: {exc}", file=sys.stderr)

    complete = not failed and all(
        str(entry.get("forward_url") or "").endswith(f"{entry.get('code')}_M_1.fq.gz")
        and str(entry.get("reverse_url") or "").endswith(f"{entry.get('code')}_M_2.fq.gz")
        for entry in entries
    )
    status = str(cfg.get("PROCESSING_DONE_STATUS" if complete else "PROCESSING_ERROR_STATUS")
                 or ("Done" if complete else "Error")).strip()
    write([mirror.batch("preprocessing", batch_code, status=status, ehio_version=__version__)],
          f"Batch '{batch_code}'")
    return 0 if complete else 1
