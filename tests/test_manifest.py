#!/usr/bin/env python3

## @file test_manifest.py
#
# Tests for crocolaketools/manifest.py and the manifest_crocolake script.
#
## @date Fri 11 Dec 2026

##########################################################################
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from crocolaketools import manifest, snapshots, validate
from crocolaketools.config import config_paths as cfgp
from crocolaketools.scripts import manifest_crocolake
##########################################################################


@pytest.fixture
def site(tmp_path, monkeypatch):
    """Config with ARGO-GDAC_PHY, ARGO_PHY and CROCOLAKE_PHY, a GDAC mirror
    with an index file, and a published 1011 snapshot."""
    gdac = tmp_path / "orig" / "ARGO-GDAC"
    (gdac / "GDAC" / "dac").mkdir(parents=True)
    (gdac / "ar_index_global_prof.txt").write_text(
        "# Title : Profile directory file\n# Date of update : 20261212040000\nfile,date\n")
    cfg = tmp_path / "cfg"
    cfg.mkdir()
    (cfg / "dask_cluster.yaml").write_text("{}\n")
    (cfg / "datasets.yaml").write_text(f"""
CROCOLAKE_PHY:
  db: CROCOLAKE
  db_type: PHY
  outdir_pq: {tmp_path}/0007/snapshots/${{RUN_DATE}}/
ARGO-GDAC_PHY:
  db: ARGO-GDAC
  db_type: PHY
  input_path: {gdac}/GDAC/dac/
  outdir_pq: {tmp_path}/1011/snapshots/${{RUN_DATE}}/
  in_crocolake: false
ARGO_PHY:
  db: ARGO
  db_type: PHY
  input_path: {tmp_path}/1011/current
  outdir_pq: {tmp_path}/1003/current/
  in_crocolake: true
""")
    monkeypatch.setenv(cfgp.CONFIG_DIR_ENV_VAR, str(cfg))
    monkeypatch.setenv(cfgp.RUN_DATE_ENV_VAR, "2026-12-12")
    monkeypatch.delenv(manifest.ENV_FILE_ENV_VAR, raising=False)
    monkeypatch.delenv("SLURM_JOB_ID", raising=False)
    for folder in ("1011/snapshots/2026-12-12", "1003/current", "0007/snapshots/2026-12-12"):
        (tmp_path / folder).mkdir(parents=True)
        pq.write_table(pa.table({"x": [1, 2, 3]}), tmp_path / folder / "part_000.parquet")
    snapshots.publish(tmp_path / "1011/snapshots/2026-12-12")
    return tmp_path


def test_without_dataset_counts_the_content(tmp_path):
    (tmp_path / "s").mkdir()
    pq.write_table(pa.table({"x": [1, 2]}), tmp_path / "s" / "a.parquet")
    m = manifest.build_manifest(tmp_path / "s")
    assert m["content"]["rows"] == 2 and m["content"]["files"] == 1
    assert m["validation"] is None and m["env"] is None
    assert m["crocolaketools"]["version"]


def test_argo_gdac_records_the_index_and_failed_reads(site):
    snap = site / "1011/snapshots/2026-12-12"
    (snap / "_failed_reads.json").write_text(json.dumps(
        {"n_files": 10, "n_failed": 1, "failed": ["x.nc"]}))
    m = manifest.build_manifest(snap, dataset="ARGO-GDAC_PHY")
    (index,) = m["gdac_index"]
    assert index["date_of_update"] == "20261212040000"
    assert index["sha256"] == manifest.sha256(site / "orig/ARGO-GDAC/ar_index_global_prof.txt")
    assert m["failed_reads"] == {"n_files": 10, "n_failed": 1, "list": "_failed_reads.json"}
    assert m["run_date"] == "2026-12-12"
    assert set(m["config"]) == {"dir", "datasets.yaml", "dask_cluster.yaml"}


def test_upstream_records_the_snapshot_current_pointed_at(site):
    m = manifest.build_manifest(site / "1003/current", dataset="ARGO_PHY")
    assert m["upstream"]["input_path"] == str(site / "1011/current")
    assert m["upstream"]["resolved"] == str(site / "1011/snapshots/2026-12-12")


def test_merged_records_each_dataset(site):
    m = manifest.build_manifest(site / "0007/snapshots/2026-12-12", dataset="CROCOLAKE_PHY")
    assert [d["dataset"] for d in m["merged_datasets"]] == ["ARGO_PHY"]
    assert "upstream" not in m


def test_validation_report_is_summarized(site):
    snap = site / "0007/snapshots/2026-12-12"
    report = validate.validate(snap, pa.schema([("x", pa.int64())]), True,
                               overrides={})
    report["checks"][0]["status"] = "overridden"
    report["overrides"] = {"schema": "reviewed"}
    validate.write_report(report, snap / validate.REPORT_FILE)
    m = manifest.build_manifest(snap)
    assert m["validation"]["overrides"] == {"schema": "reviewed"}
    assert m["validation"]["failed_checks"] == ["schema"]
    assert m["content"]["rows"] == 3


def test_script_writes_the_manifest_with_env_and_job(site, monkeypatch):
    env = site / "env.txt"
    env.write_text("# conda list\n")
    monkeypatch.setenv(manifest.ENV_FILE_ENV_VAR, str(env))
    monkeypatch.setenv("SLURM_JOB_ID", "4242")
    manifest_crocolake.main(["--dataset", "CROCOLAKE_PHY"])
    m = json.loads((site / "0007/snapshots/2026-12-12" / manifest.MANIFEST_FILE).read_text())
    assert m["jobs"] == ["4242"]
    assert m["env"]["sha256"] == manifest.sha256(env)
    assert m["dataset"] == "CROCOLAKE_PHY"


def test_manifest_does_not_break_parquet_readers(site):
    snap = site / "0007/snapshots/2026-12-12"
    manifest_crocolake.main([str(snap)])
    assert pq.read_table(snap).num_rows == 3
