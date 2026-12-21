"""--prefer-local against CLEANUP_OUTPUT_DIR: local copies, removed outputs, mixed batches."""

from __future__ import annotations

import argparse
import gzip
import os
import shutil
import time
from pathlib import Path

from ehio import cli
from tests.fake_core import FakeCoreClient
from tests.test_core_only import run, rows

ERDA = "https://sid.erda.dk/share_redirect/X"
SAMPLES = ("EHI00031", "EHI00032", "EHI00033")


def url(sample: str, mate: int, batch: str = "PRB0001") -> str:
    return f"{ERDA}/PPR/{batch}/{sample}_M_{mate}.fq.gz"


def make_local(tmp_path: Path, sample: str, mate: int, *, age_min: float = 60, batch: str = "PRB0001") -> Path:
    p = tmp_path / "PPR" / batch / "preprocessing" / "final" / f"{sample}_M_{mate}.fq.gz"
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(gzip.compress(b"ACGT\n" * 20))
    old = time.time() - age_min * 60
    os.utime(p, (old, old))
    return p


def populate(tmp_path: Path, samples=SAMPLES, **kw) -> dict:
    return {s: (make_local(tmp_path, s, 1, **kw), make_local(tmp_path, s, 2, **kw)) for s in samples}


def config(tmp_path: Path) -> dict:
    return {"ERDA_SHARE_BASE": ERDA, "EHI_PPR_OUTPUT_BASE": str(tmp_path / "PPR")}


def entries():
    return [{"assembly_code": f"EHA{i}", "hologenome_code": s,
             "forward_url": url(s, 1), "reverse_url": url(s, 2)} for i, s in enumerate(SAMPLES)]


def bin_run(tmp_path: Path):
    fake = FakeCoreClient(batches={"ABB0031": {"row": {"code": "ABB0031", "batch_type": "Individual"},
                                               "entries": entries()}})
    out = tmp_path / "s.tsv"
    args = argparse.Namespace(batch="ABB0031", sample_file=str(out), input=True, reads1_field=None,
                              reads2_field=None, core_token=None, prefer_local=True)
    assert run(config(tmp_path), fake, lambda: cli._run_binning_input(args)) == 0
    return rows(out)[1:]


def qnt_run(tmp_path: Path):
    fake = FakeCoreClient(
        mags=[{"code": "EHM1", "name": "b.fa", "fasta_url": f"{ERDA}/MAG/A/b.fa.gz",
               "completeness": 90.0, "contamination": 1.0}],
        batches={"DMB0021": {"row": {"code": "DMB0021"}, "entries": [
            {"code": f"DM{i}", "hologenome_code": s, "forward_url": url(s, 1), "reverse_url": url(s, 2)}
            for i, s in enumerate(SAMPLES)]}})
    reads = tmp_path / "reads.tsv"
    args = argparse.Namespace(batch="DMB0021", input=True, reads_file=str(reads),
                              mags_file=str(tmp_path / "m.tsv"), quality_file=str(tmp_path / "q.tsv"),
                              core_token=None, prefer_local=True)
    assert run(config(tmp_path), fake, lambda: cli._run_quantifying_input(args)) == 0
    return rows(reads)[1:]


def test_binning_input_holds_local_paths_while_upstream_output_is_present(tmp_path):
    local = populate(tmp_path)
    got = {r[0]: r for r in bin_run(tmp_path)}
    for s in SAMPLES:
        assert got[s][-2:] == [str(local[s][0]), str(local[s][1])]


def test_binning_input_falls_back_to_urls_after_the_output_dir_is_removed(tmp_path, capsys):
    populate(tmp_path)
    shutil.rmtree(tmp_path / "PPR")
    got = {r[0]: r for r in bin_run(tmp_path)}
    for s in SAMPLES:
        assert got[s][-2:] == [url(s, 1), url(s, 2)]
    err = capsys.readouterr().err
    assert err.count("ERDA (missing)") == 6
    assert "0 of 6 files local, 6 from ERDA" in err


def test_binning_input_mixes_local_paths_and_urls_per_sample(tmp_path):
    local = populate(tmp_path)
    shutil.rmtree(tmp_path / "PPR" / "PRB0001" / "preprocessing" / "final")  # drop all, restore one
    keep = make_local(tmp_path, SAMPLES[0], 1)
    keep2 = make_local(tmp_path, SAMPLES[0], 2)
    got = {r[0]: r for r in bin_run(tmp_path)}
    assert got[SAMPLES[0]][-2:] == [str(keep), str(keep2)]
    for s in SAMPLES[1:]:
        assert got[s][-2:] == [url(s, 1), url(s, 2)]
    assert local  # populated first


def test_a_sample_with_only_one_mate_left_mixes_within_the_row(tmp_path):
    populate(tmp_path)
    gone = tmp_path / "PPR/PRB0001/preprocessing/final" / f"{SAMPLES[1]}_M_2.fq.gz"
    gone.unlink()
    got = {r[0]: r for r in bin_run(tmp_path)}
    assert got[SAMPLES[1]][-2].startswith(str(tmp_path))
    assert got[SAMPLES[1]][-1] == url(SAMPLES[1], 2)


def test_log_lines_say_local_or_erda_with_the_reason(tmp_path, capsys):
    populate(tmp_path)
    (tmp_path / "PPR/PRB0001/preprocessing/final" / f"{SAMPLES[1]}_M_1.fq.gz").unlink()
    (tmp_path / "PPR/PRB0001/preprocessing/final" / f"{SAMPLES[2]}_M_1.fq.gz").write_bytes(b"")
    make_local(tmp_path, SAMPLES[2], 2, age_min=0)  # fresh
    bin_run(tmp_path)
    err = capsys.readouterr().err
    assert f"[prefer-local] {SAMPLES[0]} {SAMPLES[0]}_M_1.fq.gz: local {tmp_path}" in err
    assert f"{SAMPLES[1]} {SAMPLES[1]}_M_1.fq.gz: ERDA (missing)" in err
    assert f"{SAMPLES[2]} {SAMPLES[2]}_M_1.fq.gz: ERDA (empty)" in err
    assert f"{SAMPLES[2]} {SAMPLES[2]}_M_2.fq.gz: ERDA (too-new)" in err
    assert "s.tsv: 3 of 6 files local, 3 from ERDA" in err


def test_a_corrupt_gzip_falls_back_with_gzip_bad(tmp_path, capsys):
    p = make_local(tmp_path, SAMPLES[0], 1)
    p.write_bytes(gzip.compress(b"ACGT\n" * 5000)[:-20])
    old = time.time() - 3600
    os.utime(p, (old, old))
    bin_run(tmp_path)
    assert f"{SAMPLES[0]}_M_1.fq.gz: ERDA (gzip-bad)" in capsys.readouterr().err


def test_a_fresh_file_falls_back_and_an_aged_one_is_used(tmp_path):
    fresh = make_local(tmp_path, SAMPLES[0], 1, age_min=0)
    aged = make_local(tmp_path, SAMPLES[1], 1, age_min=30)
    got = {r[0]: r for r in bin_run(tmp_path)}
    assert got[SAMPLES[0]][-2] == url(SAMPLES[0], 1)
    assert got[SAMPLES[1]][-2] == str(aged)
    assert fresh.exists()


def test_the_min_age_boundary_follows_the_config(tmp_path):
    p = make_local(tmp_path, SAMPLES[0], 1, age_min=5)
    cfg = {**config(tmp_path), "PREFER_LOCAL_MIN_AGE_MIN": "2"}
    opts = run(cfg, FakeCoreClient(), lambda: cli._prefer_local_options(argparse.Namespace(prefer_local=True)))
    assert opts["min_age_min"] == 2.0
    from ehio.drakkar import local_copy_problem
    assert local_copy_problem(p, 2.0) == ""
    assert local_copy_problem(p, 10.0) == "too-new"


def test_quantifying_reads_use_local_paths_when_present(tmp_path):
    local = populate(tmp_path)
    got = {r[0]: r for r in qnt_run(tmp_path)}
    for s in SAMPLES:
        assert got[s][1:3] == [str(local[s][0]), str(local[s][1])]


def test_quantifying_reads_fall_back_to_urls_after_cleanup(tmp_path, capsys):
    populate(tmp_path)
    shutil.rmtree(tmp_path / "PPR")
    got = {r[0]: r for r in qnt_run(tmp_path)}
    for s in SAMPLES:
        assert got[s][1:3] == [url(s, 1), url(s, 2)]
    assert "ERDA (missing)" in capsys.readouterr().err


def test_quantifying_reads_mix_and_respect_age(tmp_path):
    aged = make_local(tmp_path, SAMPLES[0], 1)
    make_local(tmp_path, SAMPLES[0], 2)
    make_local(tmp_path, SAMPLES[1], 1, age_min=0)
    make_local(tmp_path, SAMPLES[1], 2, age_min=0)
    got = {r[0]: r for r in qnt_run(tmp_path)}
    assert got[SAMPLES[0]][1] == str(aged)
    assert got[SAMPLES[1]][1:3] == [url(SAMPLES[1], 1), url(SAMPLES[1], 2)]
    assert got[SAMPLES[2]][1:3] == [url(SAMPLES[2], 1), url(SAMPLES[2], 2)]


def test_a_symlink_pointing_outside_the_ppr_base_falls_back_to_the_url(tmp_path):
    """The resolver confines the resolved path to the output base."""
    outside = tmp_path / "elsewhere" / "x.fq.gz"
    outside.parent.mkdir()
    outside.write_bytes(gzip.compress(b"ACGT\n" * 20))
    old = time.time() - 3600
    os.utime(outside, (old, old))
    link = tmp_path / "PPR/PRB0001/preprocessing/final" / f"{SAMPLES[0]}_M_1.fq.gz"
    link.parent.mkdir(parents=True)
    link.symlink_to(outside)
    got = {r[0]: r for r in bin_run(tmp_path)}
    assert got[SAMPLES[0]][-2] == url(SAMPLES[0], 1)  # rejected, ERDA URL kept


def test_a_dangling_symlink_falls_back_to_the_url(tmp_path):
    link = tmp_path / "PPR/PRB0001/preprocessing/final" / f"{SAMPLES[0]}_M_1.fq.gz"
    link.parent.mkdir(parents=True)
    link.symlink_to(tmp_path / "nowhere")
    got = {r[0]: r for r in bin_run(tmp_path)}
    assert got[SAMPLES[0]][-2] == url(SAMPLES[0], 1)
