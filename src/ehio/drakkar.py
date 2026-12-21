"""Generate drakkar-compatible input files from ehi-core rows."""

from __future__ import annotations

import csv
import gzip
import re
import sys
import time
import zlib
from urllib.parse import urlsplit
from pathlib import Path
from typing import Any, Callable

# Assembly types declared in the batch record (EHI_ASB_BATCH_TYPE).
# The grouping itself always comes from the assembly codes of the entries; the
# type states the intent, which decides whether drakkar is called with
# --multicoverage and lets the codes be checked before the run starts.
ASSEMBLY_TYPES = ("individual", "coassembly", "multicoverage")

# drakkar's profiling types (--type, comma-separated), keyed by the words a
# DMB batch type may use for them.  ehi-core offers 'genome' and 'pangenome',
# which drakkar does not know: its workflow looks for 'genomes' and
# 'pangenomes' and, given anything else, runs nothing and reports success.
PROFILING_TYPES = {
    "genome":         "genomes",
    "genomes":        "genomes",
    "pangenome":      "pangenomes",
    "pangenomes":     "pangenomes",
    "microdiversity": "microdiversity",
}


# What a DMB batch is asked to do (ehi-core's Tasks), in the order the steps
# run: dereplicate the MAGs with dRep, profile the samples against them,
# classify them with GTDB-Tk, annotate their genes.  Dereplicate decides which
# MAGs the others work on: the ones dRep keeps, or every MAG of the batch.  A
# batch that names none of them does all four, as every DMB batch did before
# Tasks existed.
DMB_TASKS = ("dereplicate", "profile", "taxonomy", "function")
_DMB_TASK_WORDS = {
    "dereplicate":   "dereplicate",
    "dereplication": "dereplicate",
    "dereplicating": "dereplicate",
    "derep":         "dereplicate",
    "profile":    "profile",
    "profiling":  "profile",
    "taxonomy":   "taxonomy",
    "function":   "function",
    "functional": "function",
}


def normalise_dmb_tasks(value: object) -> tuple[str, ...]:
    """Return the tasks of a DMB batch, in the order they run.

    Takes the list ehi-core holds, or the same names comma-separated, ignoring
    case and punctuation.  Unrecognised names are left out, and a batch left
    with none does all of them.
    """
    if isinstance(value, (list, tuple)):
        value = ",".join(str(v) for v in value)
    named = {
        _DMB_TASK_WORDS.get(re.sub(r"[^a-z]", "", part.lower()))
        for part in str(value or "").split(",")
    }
    return tuple(task for task in DMB_TASKS if task in named) or DMB_TASKS


def normalise_assembly_type(value: object) -> str:
    """Return the canonical assembly type of a batch-type value.

    Punctuation and case are ignored, so 'Coassembly', 'co-assembly' and
    'Co assembly' all mean the same thing.  An empty or unrecognised value
    returns '', which leaves the run unchanged.
    """
    if isinstance(value, list):
        value = value[0] if value else ""
    text = re.sub(r"[^a-z]", "", str(value or "").lower())
    return text if text in ASSEMBLY_TYPES else ""


def normalise_profiling_type(value: object) -> str:
    """Return the drakkar --type of a DMB batch-type value.

    Case and punctuation are ignored and each comma-separated type is read on
    its own, so 'Genome', 'genomes' and 'genome, pangenome' all reach drakkar
    in its own words.  Unrecognised types are left out; an empty result leaves
    drakkar on its default, genomes.
    """
    if isinstance(value, list):
        value = ",".join(str(v) for v in value)
    types: list[str] = []
    for part in str(value or "").split(","):
        known = PROFILING_TYPES.get(re.sub(r"[^a-z]", "", part.lower()))
        if known and known not in types:
            types.append(known)
    return ",".join(types)


def group_samples_by_assembly(
    records: list[dict[str, Any]],
    sample_field: str,
    assembly_field: str,
) -> dict[str, list[str]]:
    """Return {assembly code: [sample, ...]} for a set of binning entries.

    One entry is one sample; entries sharing an assembly code are co-assembled
    by drakkar.  Entries without a sample or an assembly code are skipped, as
    they are by write_sample_file.
    """
    groups: dict[str, list[str]] = {}
    for rec in records:
        fields = rec.get("fields", rec)
        sample = _first(fields.get(sample_field, ""))
        assembly = _first(fields.get(assembly_field, "")) or sample
        if not sample or not assembly:
            continue
        groups.setdefault(assembly, []).append(sample)
    return groups


def check_assembly_type(
    records: list[dict[str, Any]],
    assembly_type: str,
    sample_field: str,
    assembly_field: str,
) -> tuple[str, str]:
    """Check the entry assembly codes against the declared assembly type.

    Returns an (error, warning) pair of messages, either of which may be empty.

    A multicoverage batch is the only fatal mismatch: drakkar refuses
    --multicoverage on co-assembled samples and exits without running anything,
    which would leave the batch looking successful with no output at all.  A
    mislabelled individual or co-assembly batch still runs exactly as its codes
    say, so it is only reported.
    """
    groups = group_samples_by_assembly(records, sample_field, assembly_field)
    coassembled = {code: samples for code, samples in groups.items() if len(samples) > 1}

    if assembly_type == "multicoverage" and coassembled:
        detail = "; ".join(f"{code}: {', '.join(samples)}" for code, samples in sorted(coassembled.items()))
        return (
            f"Batch type is 'Multicoverage' but {len(coassembled)} assembly code(s) are "
            f"shared by several entries ({detail}). Multicoverage assemblies must be "
            "individual — give every entry its own assembly code, or set the batch "
            "type to 'Coassembly'.",
            "",
        )
    if assembly_type == "individual" and coassembled:
        return "", (
            f"Batch type is 'Individual' but {len(coassembled)} assembly code(s) are shared "
            f"by several entries ({', '.join(sorted(coassembled))}); these will be co-assembled."
        )
    if assembly_type == "coassembly" and not coassembled:
        return "", (
            "Batch type is 'Coassembly' but every entry has its own assembly code; "
            "all assemblies will be individual."
        )
    return "", ""


def _first(value: object) -> str:
    """Return a cell as a stripped string, taking [0] of a list."""
    if isinstance(value, list):
        value = value[0] if value else ""
    return str(value).strip()


# A resolver maps an ERDA URL to the local copy of the same file, or None when
# the URL is not one ehio can place on disk (--prefer-local).
Resolver = Callable[[str], "Path | None"]


def local_copy_problem(path: Path, min_age_min: float = 10.0, gzip_check: bool = True) -> str:
    """Return why a local file cannot stand in for its ERDA copy, '' if it can.

    Reasons: missing (not a regular file), empty, too-new (modified less than
    min_age_min minutes ago, so possibly still being written) and gzip-bad (a
    .gz file that does not read through to its end).
    """
    try:
        if not path.is_file():
            return "missing"
        stat = path.stat()
    except OSError:
        return "missing"
    if stat.st_size == 0:
        return "empty"
    if time.time() - stat.st_mtime < min_age_min * 60:
        return "too-new"
    if gzip_check and path.name.endswith(".gz"):
        try:
            with gzip.open(path, "rb") as fh:
                while fh.read(1 << 20):
                    pass
        except (OSError, EOFError, zlib.error):
            return "gzip-bad"
    return ""


def localize_url(
    url: str,
    resolver: Resolver | None,
    log: Callable[[str], None],
    min_age_min: float = 10.0,
    gzip_check: bool = True,
) -> str:
    """Return the local path of a valid local copy of url, else url unchanged.

    Only http(s)/ftp/sftp URLs are considered; anything else (a local path, an
    empty cell) is returned untouched and not logged.  log receives the outcome,
    'local <path>' or 'ERDA (<reason>)', for the caller to label.
    """
    if resolver is None or not url.startswith(("http://", "https://", "ftp://", "sftp://")):
        return url
    local = resolver(url)
    if local is None:
        log("ERDA (unmapped)")
        return url
    problem = local_copy_problem(Path(local), min_age_min, gzip_check)
    if problem:
        log(f"ERDA ({problem})")
        return url
    log(f"local {local}")
    return str(local)


def _url_name(value: str) -> str:
    """File name of a URL or path, without any query or fragment."""
    return Path(urlsplit(value).path).name or value


def _prefer_local_logger(label: str, name: str, counts: list[int]) -> Callable[[str], None]:
    """Return a logger that prints one '[prefer-local]' line per file to stderr."""
    def log(outcome: str) -> None:
        counts[1] += 1
        if outcome.startswith("local "):
            counts[0] += 1
        print(f"[prefer-local] {label} {name}: {outcome}", file=sys.stderr)
    return log


def _prefer_local_summary(path: Path, counts: list[int]) -> None:
    if counts[1]:
        print(
            f"[prefer-local] {path.name}: {counts[0]} of {counts[1]} files local, "
            f"{counts[1] - counts[0]} from ERDA",
            file=sys.stderr,
        )


def write_sample_file(
    records: list[dict[str, Any]],
    path: Path,
    sample_field: str,
    reads1_field: str,
    reads2_field: str,
    assembly_field: str | None = None,
    resolver: Resolver | None = None,
    min_age_min: float = 10.0,
    gzip_check: bool = True,
) -> int:
    """Write a drakkar sample info TSV (used by preprocessing and binning).

    Columns: sample[, assembly], rawreads1, rawreads2
    When assembly_field is provided an 'assembly' column is written; drakkar
    groups rows with the same assembly value into a co-assembly automatically.
    With a resolver, each URL that has a valid local copy is replaced by that
    local path (see localize_url); the choice is logged per file to stderr.
    Returns the number of rows written.
    """
    columns = ["sample", "assembly", "rawreads1", "rawreads2"] if assembly_field else ["sample", "rawreads1", "rawreads2"]

    counts = [0, 0]
    rows = []
    for rec in records:
        fields = rec.get("fields", rec)
        sample    = _first(fields.get(sample_field, ""))
        rawreads1 = _first(fields.get(reads1_field, ""))
        rawreads2 = _first(fields.get(reads2_field, ""))
        if not sample or not rawreads1:
            continue
        if resolver is not None:
            rawreads1 = localize_url(rawreads1, resolver, _prefer_local_logger(sample, _url_name(rawreads1), counts), min_age_min, gzip_check)
            rawreads2 = localize_url(rawreads2, resolver, _prefer_local_logger(sample, _url_name(rawreads2), counts), min_age_min, gzip_check)
        row: dict[str, str] = {"sample": sample, "rawreads1": rawreads1, "rawreads2": rawreads2}
        if assembly_field:
            row["assembly"] = _first(fields.get(assembly_field, sample))
        rows.append(row)

    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=columns, delimiter="\t")
        writer.writeheader()
        writer.writerows(rows)
    _prefer_local_summary(path, counts)
    return len(rows)


def verify_input_files(
    records: list[dict[str, Any]],
    sample_field: str,
    path_fields: list[str],
) -> list[tuple[str, str]]:
    """Check that all local file paths referenced in records actually exist.

    Returns a list of (sample, path) pairs for every path that is missing.
    Paths that look like URLs (http/https/ftp/sftp) are skipped — they cannot
    be verified without a network round-trip.
    """
    missing: list[tuple[str, str]] = []
    for rec in records:
        fields = rec.get("fields", rec)
        sample = str(fields.get(sample_field, "")).strip()
        for fld in path_fields:
            raw = fields.get(fld, "")
            if isinstance(raw, list):
                raw = raw[0] if raw else ""
            path_str = str(raw).strip()
            if not path_str:
                continue
            if path_str.startswith(("http://", "https://", "ftp://", "sftp://")):
                continue  # remote URL — cannot check locally
            if not Path(path_str).exists():
                missing.append((sample, path_str))
    return missing


def verify_remote_urls(
    records: list[dict[str, Any]],
    sample_field: str,
    url_fields: list[str],
    timeout: float = 20.0,
) -> list[tuple[str, str, str]]:
    """Check that every remote URL referenced in records can be downloaded.

    Only headers (or the first byte) are fetched, and duplicate URLs are
    checked once.  Local paths are ignored — verify_input_files covers those.
    Returns a list of (sample, url, reason) triples for the unreachable URLs.
    """
    from ehio.urls import check_urls, is_remote_url

    owners: list[tuple[str, str]] = []  # (sample, url)
    for rec in records:
        fields = rec.get("fields", rec)
        sample = str(fields.get(sample_field, "")).strip()
        for fld in url_fields:
            raw = fields.get(fld, "")
            if isinstance(raw, list):
                raw = raw[0] if raw else ""
            url = str(raw).strip()
            if url and is_remote_url(url):
                owners.append((sample, url))

    failures = check_urls([url for _, url in owners], timeout=timeout)
    return [(sample, url, failures[url]) for sample, url in owners if url in failures]


# ---------------------------------------------------------------------------
# drakkar output layout
# ---------------------------------------------------------------------------

# drakkar 2.5.0 moved run metadata into a 'logging/' subdirectory of the
# output directory. Earlier versions wrote it into the output root. A batch
# can span the upgrade, so both layouts are read.
LOGGING_DIRNAME = "logging"

# Run metadata is 'drakkar_<run id>.yaml', the run id being the UTC launch
# timestamp.  The glob alone would also match the benchmark roll-up an older
# drakkar wrote beside it as 'drakkar_<run id>_resources.yaml', so the whole
# name is matched instead.
RUN_METADATA_GLOBS = ("drakkar_*.yaml", "drakkar_*.yml")
RUN_METADATA_RE = re.compile(r"drakkar_(\d{8}-\d{6})\.ya?ml")


def drakkar_run_dirs(output_dir: str | Path) -> list[Path]:
    """Return the directories that hold a run's own files, current layout first.

    A directory that does not exist is still returned — globbing it simply
    yields nothing — so callers can treat both layouts alike.
    """
    directory = Path(output_dir)
    return [directory / LOGGING_DIRNAME, directory]


def find_run_metadata(output_dir: str | Path) -> list[Path]:
    """Return the run metadata files of a drakkar output directory, oldest first.

    drakkar writes one 'drakkar_<run id>.yaml' per launch, so an output
    directory holds one file per drakkar run it has seen.  Both layouts are
    searched and a run id found in both is taken from the logging directory,
    the same precedence drakkar applies.  Ordering is by run id, which is the
    UTC launch timestamp, so the files come back in the order they were run.
    """
    found: dict[str, Path] = {}
    for directory in drakkar_run_dirs(output_dir):
        for pattern in RUN_METADATA_GLOBS:
            for path in directory.glob(pattern):
                match = RUN_METADATA_RE.fullmatch(path.name)
                if not match or not path.is_file():
                    continue
                found.setdefault(match.group(1), path)
    return [found[run_id] for run_id in sorted(found)]


# The drakkar commands that run a workflow, and so account for part of the
# results in an output directory.  Older drakkar versions wrote run metadata
# for their read-only commands too — 'drakkar config' leaves a file in whatever
# directory it was run from — and those runs produced nothing.
WORKFLOW_COMMANDS = frozenset({
    "complete",
    "preprocessing",
    "cataloging",
    "profiling",
    "dereplicating",
    "annotating",
    "amr",
    "inspecting",
    "expressing",
})


def _read_metadata_fields(metadata_path: str | Path) -> dict[str, str]:
    """Return the 'command' and 'drakkar_version' of a run metadata file.

    Missing keys come back as ''.  A run killed while its metadata was being
    written leaves a truncated file, which yaml refuses as a whole; both keys
    sit on a line of their own, so they can still be read.
    """
    try:
        text = Path(metadata_path).read_text(encoding="utf-8", errors="replace")
    except OSError:
        return {}

    fields: dict[str, str] = {}
    try:
        import yaml
        data = yaml.safe_load(text)
    except Exception:  # noqa: BLE001 — a broken file is not worth a traceback
        data = None
    if isinstance(data, dict):
        fields = {key: str(data.get(key) or "").strip()
                  for key in ("command", "drakkar_version")}
    for key in ("command", "drakkar_version"):
        if fields.get(key):
            continue
        match = re.search(rf"^{key}:\s*['\"]?([^'\"\s]+)", text, re.MULTILINE)
        fields[key] = match.group(1) if match else ""
    return fields


def read_drakkar_version(metadata_path: str | Path) -> str:
    """Return the drakkar version recorded in one run metadata file, or ''."""
    return _read_metadata_fields(metadata_path).get("drakkar_version", "")


def drakkar_versions_used(output_dir: str | Path) -> list[str]:
    """Return the drakkar versions that produced an output directory.

    One entry per distinct version, in the order the runs happened.  A batch
    normally reports a single version; one that spans a drakkar upgrade —
    launched with one version and resumed or continued with another — reports
    every version that did part of the work.  A failed run counts, since the
    run resuming it builds on what it left behind; a run of a command that
    executes no workflow does not.
    """
    versions: list[str] = []
    for path in find_run_metadata(output_dir):
        fields = _read_metadata_fields(path)
        command = fields.get("command", "")
        if command and command not in WORKFLOW_COMMANDS:
            continue
        version = fields.get("drakkar_version", "")
        if version and version not in versions:
            versions.append(version)
    return versions


def format_drakkar_versions(versions: list[str]) -> str:
    """Join the versions of a batch as they are recorded ('2.4.4/2.5.0')."""
    return "/".join(versions)


def write_quality_file(
    records: list[dict[str, Any]],
    path: Path,
    name_field: str,
    completeness_field: str,
    contamination_field: str,
) -> int:
    """Write a MAG quality TSV for drakkar profiling.

    Columns: genome, completeness, contamination
    Returns the number of rows written.
    """
    def _val(v: object) -> object:
        if isinstance(v, list):
            v = v[0] if v else ""
        return v if v is not None else ""

    rows = []
    for rec in records:
        fields = rec.get("fields", rec)
        genome = str(_val(fields.get(name_field, ""))).strip()
        if not genome:
            continue
        rows.append({
            "genome":        genome,
            "completeness":  _val(fields.get(completeness_field, "")),
            "contamination": _val(fields.get(contamination_field, "")),
        })

    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=["genome", "completeness", "contamination"], delimiter="\t")
        writer.writeheader()
        writer.writerows(rows)
    return len(rows)


def write_bins_file(
    records: list[dict[str, Any]],
    path: Path,
    bins_field: str,
    resolver: Resolver | None = None,
    min_age_min: float = 10.0,
    gzip_check: bool = True,
) -> int:
    """Write a bins path file for drakkar profiling/quantifying.

    One bin path per line; with a resolver, URLs with a valid local copy are
    replaced by it (see localize_url). Returns the number of paths written.
    """
    counts = [0, 0]
    paths = []
    for rec in records:
        fields = rec.get("fields", rec)
        bin_path = str(fields.get(bins_field, "")).strip()
        if bin_path:
            if resolver is not None:
                name = _url_name(bin_path)
                bin_path = localize_url(bin_path, resolver, _prefer_local_logger(name, name, counts), min_age_min, gzip_check)
            paths.append(bin_path)

    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for p in paths:
            fh.write(p + "\n")
    _prefer_local_summary(path, counts)
    return len(paths)


# ---------------------------------------------------------------------------
# AMR manifest
# ---------------------------------------------------------------------------

# Assembly types accepted by 'drakkar amr'; the type picks the Prodigal mode
# and whether RGI is run with --low_quality.
AMR_ASSEMBLY_TYPES = ("metagenome", "isolate")
AMR_MANIFEST_COLUMNS = ["assembly_id", "assembly_path", "assembly_type"]


def normalise_amr_assembly_type(value: object, default: str = "metagenome") -> str:
    """Return the canonical AMR assembly type of a batch-type value.

    Case and punctuation are ignored, so 'Metagenome' and 'meta-genome' both
    mean the same thing.  An empty or unrecognised value returns `default`,
    which is what drakkar assumes when the manifest does not say.
    """
    if isinstance(value, list):
        value = value[0] if value else ""
    text = re.sub(r"[^a-z]", "", str(value or "").lower())
    return text if text in AMR_ASSEMBLY_TYPES else default


def write_amr_manifest(
    rows: list[dict[str, str]],
    path: Path,
    assembly_type: str = "metagenome",
) -> int:
    """Write the assembly manifest 'drakkar amr -f' reads.

    Columns: assembly_id, assembly_path, assembly_type.  Every path must be a
    local file — drakkar inspects and hashes each assembly before the run and
    has no downloader of its own, so URLs are fetched by 'ehio amr --input'
    before this is called.  Rows without an id or a path are skipped.
    Returns the number of rows written.
    """
    written = []
    for row in rows:
        assembly_id = str(row.get("assembly_id", "")).strip()
        assembly_path = str(row.get("assembly_path", "")).strip()
        if not assembly_id or not assembly_path:
            continue
        written.append({
            "assembly_id": assembly_id,
            "assembly_path": assembly_path,
            "assembly_type": normalise_amr_assembly_type(
                row.get("assembly_type"), default=assembly_type
            ),
        })

    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=AMR_MANIFEST_COLUMNS, delimiter="\t")
        writer.writeheader()
        writer.writerows(written)
    return len(written)
