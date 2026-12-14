"""Merge preprocessing reads and register only complete source counts."""

from __future__ import annotations

import gzip
import io
import shutil
import urllib.request
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlparse
from unittest.mock import patch

import pytest

from ehio import cli, merge, transfer, urls
from tests.fake_core import FakeCoreClient, merge_batch, using


CONFIG = {
    "SFTP_HOST": "erda", "SFTP_USER": "user", "SFTP_PORT": "22",
    "SFTP_REMOTE_BASE": "/Data", "ERDA_SHARE_BASE": "https://erda/share",
    "PROCESSING_DONE_STATUS": "Done", "PROCESSING_ERROR_STATUS": "Error",
}


def _entries(tmp_path: Path) -> tuple[list[dict], dict[str, bytes]]:
    entries = []
    original = {}
    for merged, source_codes in (("PR01234", ("PR00001", "PR00002")),
                                 ("PR01235", ("PR00003", "PR00004"))):
        sources = []
        for source_code in source_codes:
            source = {"code": source_code, "reads_pre_fastp": 5,
                      "bases_pre_fastp": 20 if source_code.endswith(("1", "3")) else None,
                      "host_reads": 0, "nonpareil_C": 0.9,
                      "host_duplicate_fraction": 0.1, "bam_url": "https://bad/bam"}
            for mate, field in ((1, "forward_url"), (2, "reverse_url")):
                path = tmp_path / "input" / f"{source_code}_M_{mate}.fq.gz"
                path.parent.mkdir(parents=True, exist_ok=True)
                payload = f"@{source_code}/{mate}\nACGT\n+\n!!!!\n".encode()
                path.write_bytes(gzip.compress(payload))
                original[path.name] = path.read_bytes()
                source[field] = path.as_uri()
            sources.append(source)
        entries.append({"code": merged, "hologenome_code": merged,
                        "sample_code": "S1", "reference_genome_code": "RG1",
                        "forward_url": None, "reverse_url": None, "sources": sources})
    return entries, original


def _run(fake: FakeCoreClient, tmp_path: Path, uploads: dict[str, bytes], *flags: str,
         fail_upload: str | None = None) -> int:
    class FakeSFTP:
        def __init__(self, **kwargs):
            assert kwargs["host"] == "erda"

        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

        def upload_flat(self, files, remote_dir, **kwargs):
            assert remote_dir == "/Data/PPR/PRB0001"
            assert kwargs["skip_existing"] is False
            if fail_upload and files[0].name.startswith(fail_upload):
                raise OSError("SFTP failed")
            for path in files:
                uploads[path.name] = path.read_bytes()
            return len(files), 0

    with using(fake), patch.object(cli.cfg, "get", side_effect=lambda k, d=None: CONFIG.get(k, d)), \
         patch.object(transfer, "SFTPTransfer", FakeSFTP):
        return cli.main(["preprocessing", "--merge", "-b", "PRB0001", "-l",
                         str(tmp_path / "work"), *flags])


def test_merge_uploads_concatenated_members_and_complete_counts(tmp_path):
    entries, original = _entries(tmp_path)
    fake = FakeCoreClient(batches={"PRB0001": merge_batch(entries)})
    uploads = {}
    assert _run(fake, tmp_path, uploads) == 0
    assert fake.batch_entries_calls == [("preprocessing_batches", "PRB0001")]
    assert len(uploads) == 4
    for entry in entries:
        for mate in (1, 2):
            name = f"{entry['code']}_M_{mate}.fq.gz"
            expected = b"".join(original[f"{source['code']}_M_{mate}.fq.gz"]
                                for source in entry["sources"])
            assert uploads[name] == expected
            assert len(gzip.decompress(uploads[name]).splitlines()) == 8
        assert entry["forward_url"] == f"https://erda/share/PPR/PRB0001/{entry['code']}_M_1.fq.gz"
    rows = fake.rows("preprocessings")
    assert len(rows) == 2
    for row in rows:
        assert row["values"]["reads_pre_fastp"] == 10
        assert row["values"]["host_reads"] == 0
        assert "bases_pre_fastp" not in row["values"]
        assert not any(key.startswith("nonpareil_") for key in row["values"])
        assert not {"host_duplicate_fraction", "bam_url", "singlem_fraction",
                    "average_genome_size", "bacterial_archaeal_bases"} & row["values"].keys()
    assert fake.rows("preprocessing_batches")[-1]["values"]["status"] == "Done"
    assert "drakkar_version" not in fake.rows("preprocessing_batches")[-1]["values"]
    assert not list((tmp_path / "work").iterdir())


def test_one_upload_failure_does_not_stop_later_merger(tmp_path, capsys):
    entries, _ = _entries(tmp_path)
    fake = FakeCoreClient(batches={"PRB0001": merge_batch(entries)})
    uploads = {}
    assert _run(fake, tmp_path, uploads, fail_upload="PR01234") == 1
    assert "PR01234: SFTP failed" in capsys.readouterr().err
    assert {row["key"]["code"] for row in fake.rows("preprocessings")} == {"PR01235"}
    assert fake.rows("preprocessing_batches")[-1]["values"]["status"] == "Error"
    assert list((tmp_path / "work" / "PR01234" / "sources").glob("*.fq.gz"))
    assert not list((tmp_path / "work" / "PR01234").glob("*.fq.gz"))
    assert not (tmp_path / "work" / "PR01235").exists()


def test_resume_and_rerun(tmp_path):
    entries, _ = _entries(tmp_path)
    fake = FakeCoreClient(batches={"PRB0001": merge_batch(entries)})
    uploads = {}
    assert _run(fake, tmp_path, uploads) == 0
    uploads.clear()
    assert _run(fake, tmp_path, uploads) == 0
    assert uploads == {}
    entries[0]["reverse_url"] = None
    assert _run(fake, tmp_path, uploads) == 0
    assert set(uploads) == {"PR01234_M_1.fq.gz", "PR01234_M_2.fq.gz"}
    uploads.clear()
    assert _run(fake, tmp_path, uploads, "--rerun") == 0
    assert len(uploads) == 4


def test_dry_run_reads_core_without_io(tmp_path, capsys):
    entries, _ = _entries(tmp_path)
    entries[0]["sources"][0]["forward_url"] = None
    fake = FakeCoreClient(batches={"PRB0001": merge_batch(entries)})
    uploads = {}
    with patch.object(urls, "download_url", side_effect=AssertionError("downloaded")):
        assert _run(fake, tmp_path, uploads, "--dry-run") == 0
    out = capsys.readouterr().out
    assert "PR01234: sources PR00001, PR00002; 1 missing URL(s)" in out
    assert fake.upserts == []
    assert uploads == {}
    assert not (tmp_path / "work").exists()


def test_regular_batch_is_refused(tmp_path, capsys):
    entries, _ = _entries(tmp_path)
    fake = FakeCoreClient(batches={"PRB0001": merge_batch(entries, "Regular")})
    with pytest.raises(SystemExit) as exc:
        _run(fake, tmp_path, {})
    assert exc.value.code == 1
    assert "not a Merge preprocessing batch" in capsys.readouterr().err
    assert fake.upserts == []


def test_missing_source_url_fails_only_that_merger(tmp_path, capsys):
    entries, _ = _entries(tmp_path)
    entries[0]["sources"][1]["reverse_url"] = None
    fake = FakeCoreClient(batches={"PRB0001": merge_batch(entries)})
    uploads = {}
    assert _run(fake, tmp_path, uploads) == 1
    assert "PR01234: source PR00002 R2: missing reverse_url" in capsys.readouterr().err
    assert set(uploads) == {"PR01235_M_1.fq.gz", "PR01235_M_2.fq.gz"}
    assert not (tmp_path / "work" / "PR01234").exists()


@pytest.mark.parametrize("kind", ["merged", "source"])
@pytest.mark.parametrize("bad_code", [".", "..", "../x", "a/b"])
def test_unsafe_codes_fail_without_touching_other_paths(tmp_path, capsys, kind, bad_code):
    entries, _ = _entries(tmp_path)
    if kind == "merged":
        entries[0]["code"] = bad_code
    else:
        entries[0]["sources"][0]["code"] = bad_code
    sentinel = tmp_path / "x"
    sentinel.write_text("untouched")
    fake = FakeCoreClient(batches={"PRB0001": merge_batch(entries)})
    uploads = {}
    assert _run(fake, tmp_path, uploads) == 1
    assert "invalid" in capsys.readouterr().err
    assert sentinel.read_text() == "untouched"
    assert set(uploads) == {"PR01235_M_1.fq.gz", "PR01235_M_2.fq.gz"}
    assert not list((tmp_path / "work").iterdir())


@pytest.mark.parametrize("bad_bytes", [
    b"<html>temporary error</html>",
    gzip.compress(b"@read\nACGT\n+\n!!!!\n")[:-5],
])
def test_bad_source_is_retried_once_and_removed(tmp_path, capsys, bad_bytes):
    entries, _ = _entries(tmp_path)
    bad_url = entries[0]["sources"][0]["forward_url"]
    Path(urllib.request.url2pathname(urlparse(bad_url).path)).write_bytes(bad_bytes)
    fake = FakeCoreClient(batches={"PRB0001": merge_batch(entries)})
    uploads = {}
    with patch.object(urls, "download_url", wraps=urls.download_url) as download:
        assert _run(fake, tmp_path, uploads) == 1
    assert sum(call.args[0] == bad_url for call in download.call_args_list) == 2
    assert "PR01234: source PR00001 R1: invalid gzip/FASTQ after retry" in capsys.readouterr().err
    assert not (tmp_path / "work" / "PR01234" / "sources" / "PR00001_M_1.fq.gz").exists()
    assert not list((tmp_path / "work").rglob("*.part"))
    assert set(uploads) == {"PR01235_M_1.fq.gz", "PR01235_M_2.fq.gz"}


def test_stale_corrupt_cache_is_replaced(tmp_path):
    entries, original = _entries(tmp_path)
    source_dir = tmp_path / "work" / "PR01234" / "sources"
    source_dir.mkdir(parents=True)
    (source_dir / "PR00001_M_1.fq.gz").write_bytes(b"<html>stale</html>")
    fake = FakeCoreClient(batches={"PRB0001": merge_batch(entries)})
    uploads = {}
    with patch.object(urls, "download_url", wraps=urls.download_url) as download:
        assert _run(fake, tmp_path, uploads) == 0
    bad_url = entries[0]["sources"][0]["forward_url"]
    assert sum(call.args[0] == bad_url for call in download.call_args_list) == 1
    assert uploads["PR01234_M_1.fq.gz"].startswith(original["PR00001_M_1.fq.gz"])
    assert not source_dir.exists()


def test_source_mate_read_count_mismatch_fails_only_that_merger(tmp_path, capsys):
    entries, _ = _entries(tmp_path)
    path = Path(urllib.request.url2pathname(
        urlparse(entries[0]["sources"][0]["reverse_url"]).path))
    path.write_bytes(gzip.compress(b"@one\nACGT\n+\n!!!!\n@two\nACGT\n+\n!!!!\n"))
    fake = FakeCoreClient(batches={"PRB0001": merge_batch(entries)})
    uploads = {}
    assert _run(fake, tmp_path, uploads) == 1
    assert "source PR00001 R1/R2 read count mismatch (1 and 2)" in capsys.readouterr().err
    assert set(uploads) == {"PR01235_M_1.fq.gz", "PR01235_M_2.fq.gz"}
    assert not list((tmp_path / "work").rglob("*.part"))


def test_sources_are_concatenated_in_pr_code_order(tmp_path):
    entries, original = _entries(tmp_path)
    entries[0]["sources"].reverse()
    fake = FakeCoreClient(batches={"PRB0001": merge_batch(entries)})
    uploads = {}
    assert _run(fake, tmp_path, uploads) == 0
    assert uploads["PR01234_M_1.fq.gz"] == (
        original["PR00001_M_1.fq.gz"] + original["PR00002_M_1.fq.gz"])


def test_low_space_fails_before_download_and_leaves_no_parts(tmp_path, capsys):
    entries, _ = _entries(tmp_path)
    fake = FakeCoreClient(batches={"PRB0001": merge_batch(entries)})
    uploads = {}
    real_usage = shutil.disk_usage

    def usage(path):
        return SimpleNamespace(free=0) if "PR01234" in str(path) else real_usage(path)

    with patch.object(merge.shutil, "disk_usage", side_effect=usage), \
         patch.object(urls, "download_url", wraps=urls.download_url) as download:
        assert _run(fake, tmp_path, uploads) == 1
    first_urls = {source[field] for source in entries[0]["sources"]
                  for field in ("forward_url", "reverse_url")}
    assert not any(call.args[0] in first_urls for call in download.call_args_list)
    assert "source PR00001 R1: download failed: insufficient free disk space" in capsys.readouterr().err
    assert not list((tmp_path / "work").rglob("*.part"))
    assert set(uploads) == {"PR01235_M_1.fq.gz", "PR01235_M_2.fq.gz"}


@pytest.mark.parametrize("urls_held", [
    ("https://erda/share/PPR/PRB0001/PR01234_M_1.fq.gz", None),
    ("https://erda/share/other_1.fq.gz", "https://erda/share/other_2.fq.gz"),
])
def test_partial_or_unrelated_urls_trigger_merge(tmp_path, urls_held):
    entries, _ = _entries(tmp_path)
    entries[0]["forward_url"], entries[0]["reverse_url"] = urls_held
    fake = FakeCoreClient(batches={"PRB0001": merge_batch(entries)})
    uploads = {}
    assert _run(fake, tmp_path, uploads) == 0
    assert {"PR01234_M_1.fq.gz", "PR01234_M_2.fq.gz"} <= uploads.keys()


@pytest.mark.parametrize("mode", ["--input", "--output"])
def test_dry_run_is_rejected_outside_merge(tmp_path, capsys, mode):
    with pytest.raises(SystemExit) as exc:
        cli.main(["preprocessing", mode, "-b", "PRB0001", "-l", str(tmp_path),
                  "--dry-run"])
    assert exc.value.code == 2
    assert "--dry-run is only valid with preprocessing --merge" in capsys.readouterr().err


def test_short_content_length_is_retried_and_removed(tmp_path, capsys):
    entries, _ = _entries(tmp_path)
    bad_url = "https://example.test/PR00001_M_1.fq.gz"
    entries[0]["sources"][0]["forward_url"] = bad_url
    fake = FakeCoreClient(batches={"PRB0001": merge_batch(entries)})
    uploads = {}
    real_open = urllib.request.urlopen
    gets = []

    class ShortResponse(io.BytesIO):
        headers = {"Content-Length": "100"}

        def __enter__(self):
            return self

        def __exit__(self, *_):
            self.close()

    def short_open(request, timeout=None):
        if request.full_url == bad_url:
            if request.get_method() == "GET":
                gets.append(request)
            return ShortResponse(b"short")
        return real_open(request, timeout=timeout)

    with patch.object(urls.urllib.request, "urlopen", side_effect=short_open):
        assert _run(fake, tmp_path, uploads) == 1
    assert len(gets) == 2
    assert "source PR00001 R1: download failed after retry: short download" in capsys.readouterr().err
    assert not list((tmp_path / "work").rglob("*.part"))
    assert set(uploads) == {"PR01235_M_1.fq.gz", "PR01235_M_2.fq.gz"}
