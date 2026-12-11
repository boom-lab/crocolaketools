#!/usr/bin/env python3

## @file test_validate.py
#
# Tests for crocolaketools/validate.py and the validate_crocolake script.
#
## @date Fri 11 Dec 2026

##########################################################################
import json
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from crocolaketools import snapshots, validate
from crocolaketools.converter.converter import crocolake_reference_schema
from crocolaketools.schemas import argo_schema
from crocolaketools.scripts import validate_crocolake
##########################################################################

REFERENCE = crocolake_reference_schema("PHY")


def table(rows=100, db_name="ARGO", temp=10.0, temp_qc=1, nulls=0, extra=None):
    cols = {
        "DB_NAME": pa.array([db_name] * rows, pa.string()),
        "LATITUDE": pa.array([10.0] * rows, pa.float64()),
        "LONGITUDE": pa.array([20.0] * rows, pa.float64()),
        "TEMP": pa.array([None] * nulls + [temp] * (rows - nulls), pa.float32()),
        "TEMP_QC": pa.array([temp_qc] * rows, pa.uint8()),
    }
    cols.update(extra or {})
    return pa.table(cols)


def write(folder, *tables, row_group_size=None):
    folder.mkdir(parents=True, exist_ok=True)
    for i, t in enumerate(tables):
        pq.write_table(t, folder / f"part_{i:03d}.parquet", row_group_size=row_group_size)
    return folder


def run(cand, prev, **kw):
    return validate.validate(cand, REFERENCE, False, previous=prev, **kw)


def status(report, name):
    return next(c["status"] for c in report["checks"] if c["name"] == name)


class TestChecks:

    def test_same_data_passes(self, tmp_path):
        prev = write(tmp_path / "prev", table(), table())
        cand = write(tmp_path / "cand", table(), table())
        report = run(cand, prev)
        assert report["result"] == "pass"
        assert report["rows"] == 200 and report["files"] == 2

    def test_growth_beyond_tolerance_fails(self, tmp_path):
        prev = write(tmp_path / "prev", table(100))
        cand = write(tmp_path / "cand", table(111))
        assert status(run(cand, prev), "rows") == "fail"
        assert status(run(cand, prev, tolerances=validate.Tolerances(max_row_growth=0.2)),
                      "rows") == "pass"

    def test_shrink_beyond_tolerance_fails(self, tmp_path):
        prev = write(tmp_path / "prev", table(100))
        assert status(run(write(tmp_path / "c1", table(99)), prev), "rows") == "pass"
        assert status(run(write(tmp_path / "c2", table(97)), prev), "rows") == "fail"

    def test_override_is_reported_and_does_not_fail(self, tmp_path):
        prev = write(tmp_path / "prev", table(100))
        cand = write(tmp_path / "cand", table(50))
        report = run(cand, prev, overrides={"rows": "Argo removed a DAC", "nulls": "unused"})
        assert report["result"] == "pass"
        assert status(report, "rows") == "overridden"
        # only overrides of failing checks are recorded
        assert report["overrides"] == {"rows": "Argo removed a DAC"}

    def test_override_of_an_unknown_check_is_an_error(self, tmp_path):
        prev = write(tmp_path / "prev", table())
        with pytest.raises(ValueError, match="did not run"):
            run(write(tmp_path / "cand", table()), prev, overrides={"rowz": "typo"})

    def test_column_not_in_reference_fails(self, tmp_path):
        extra = {"MYSTERY": pa.array([1.0] * 100, pa.float32())}
        cand = write(tmp_path / "cand", table(extra=extra))
        assert status(run(cand, None), "schema") == "fail"

    def test_wrong_type_fails(self, tmp_path):
        t = table().set_column(3, "TEMP", pa.array([10.0] * 100, pa.float64()))
        cand = write(tmp_path / "cand", t)
        report = run(cand, None)
        assert status(report, "schema") == "fail"
        assert "TEMP: double (expected float)" in report["checks"][0]["detail"]

    def test_column_lost_since_previous_fails(self, tmp_path):
        prev = write(tmp_path / "prev", table())
        cand = write(tmp_path / "cand", table().drop_columns(["TEMP_QC"]))
        assert status(run(cand, prev), "schema_vs_previous") == "fail"

    def test_raw_argo_must_equal_the_packaged_schema(self, tmp_path):
        schema = argo_schema("PHY")
        good = write(tmp_path / "good", schema.empty_table())
        assert validate.validate(good, schema, True)["checks"][0]["status"] == "pass"
        bad = write(tmp_path / "bad", schema.empty_table().drop_columns(["PRES"]))
        assert validate.validate(bad, schema, True)["checks"][0]["status"] == "fail"

    def test_null_increase_fails(self, tmp_path):
        prev = write(tmp_path / "prev", table(nulls=0))
        assert status(run(write(tmp_path / "c1", table(nulls=4)), prev), "nulls") == "pass"
        assert status(run(write(tmp_path / "c2", table(nulls=6)), prev), "nulls") == "fail"

    def test_new_outlier_fails(self, tmp_path):
        prev = write(tmp_path / "prev", table(temp=10.0))
        report = run(write(tmp_path / "cand", table(temp=99.0)), prev)
        assert status(report, "ranges") == "fail"

    def test_outlier_already_in_previous_passes_unless_strict(self, tmp_path):
        prev = write(tmp_path / "prev", table(temp=99.0))
        cand = write(tmp_path / "cand", table(temp=99.0))
        assert status(run(cand, prev), "ranges") == "pass"
        strict = validate.Tolerances(strict_ranges=True)
        assert status(run(cand, prev, tolerances=strict), "ranges") == "fail"

    def test_worse_outlier_fails(self, tmp_path):
        prev = write(tmp_path / "prev", table(temp=50.0))
        assert status(run(write(tmp_path / "cand", table(temp=60.0)), prev), "ranges") == "fail"

    def test_qc_flag_out_of_domain_fails(self, tmp_path):
        prev = write(tmp_path / "prev", table(temp_qc=10))
        report = run(write(tmp_path / "cand", table(temp_qc=10)), prev)
        assert status(report, "ranges") == "fail"

    def test_missing_merged_dataset_fails(self, tmp_path):
        cand = write(tmp_path / "cand", table(db_name="ARGO"), table(db_name="GLODAP"))
        ok = run(cand, None, expected_datasets=["ARGO", "GLODAP"])
        assert status(ok, "merged_datasets") == "pass"
        bad = run(cand, None, expected_datasets=["ARGO", "GLODAP", "SPOTS"])
        assert status(bad, "merged_datasets") == "fail"

    def test_dataset_inside_a_mixed_row_group_is_found(self, tmp_path):
        mixed = pa.concat_tables([table(10, db_name="ARGO"), table(10, db_name="SPOTS")])
        cand = write(tmp_path / "cand", mixed, row_group_size=1000)
        report = run(cand, None, expected_datasets=["ARGO", "SPOTS"])
        assert status(report, "merged_datasets") == "pass"

    def test_unreadable_file_fails(self, tmp_path):
        prev = write(tmp_path / "prev", table(), table())
        cand = write(tmp_path / "cand", table(), table())
        data = (cand / "part_001.parquet").read_bytes()
        (cand / "part_001.parquet").write_bytes(data[: len(data) // 2])
        report = run(cand, prev)
        assert report["result"] == "fail"
        assert "unreadable" in next(c["detail"] for c in report["checks"] if c["name"] == "files")

    def test_empty_folder_fails(self, tmp_path):
        (tmp_path / "cand").mkdir()
        report = run(tmp_path / "cand", None)
        assert report["result"] == "fail"
        assert [c["name"] for c in report["checks"]] == ["files"]

    def test_size_change_beyond_tolerance_fails(self, tmp_path):
        prev = write(tmp_path / "prev", table(), table(), table(), table())
        cand = write(tmp_path / "cand", table(), table(), table(), table(98))
        report = run(cand, prev, tolerances=validate.Tolerances(max_bytes_change=0.1))
        assert status(report, "files") == "pass"
        prev2 = write(tmp_path / "prev2", *[table()] * 8)
        report = run(cand, prev2, tolerances=validate.Tolerances(max_row_shrink=1.0))
        assert status(report, "files") == "fail"


class TestPreviousSnapshot:

    def test_published_snapshot_is_the_previous(self, tmp_path):
        old = write(tmp_path / "snapshots" / "2026-12-05", table())
        write(tmp_path / "snapshots" / "2026-12-10", table())
        cand = write(tmp_path / "snapshots" / "2026-12-12", table())
        snapshots.publish(old)
        assert validate.previous_snapshot(cand) == old

    def test_newest_older_snapshot_when_current_is_the_candidate(self, tmp_path):
        write(tmp_path / "snapshots" / "2026-12-05", table())
        older = write(tmp_path / "snapshots" / "2026-12-10", table())
        cand = write(tmp_path / "snapshots" / "2026-12-12", table())
        write(tmp_path / "snapshots" / "2026-12-19", table())
        snapshots.publish(cand)
        assert validate.previous_snapshot(cand) == older

    def test_no_previous_outside_the_snapshot_layout(self, tmp_path):
        assert validate.previous_snapshot(write(tmp_path / "current", table())) is None


class TestScript:

    def test_pass_writes_the_report_in_the_snapshot(self, tmp_path, capsys):
        write(tmp_path / "snapshots" / "2026-12-05", table())
        cand = write(tmp_path / "snapshots" / "2026-12-12", table())
        with pytest.raises(SystemExit) as e:
            validate_crocolake.main([str(cand), "--db-type", "PHY"])
        assert e.value.code == 0
        report = json.loads((cand / validate.REPORT_FILE).read_text())
        assert report["result"] == "pass"
        assert report["previous"].endswith("2026-12-05")
        assert "PASS:" in capsys.readouterr().out

    def test_fail_exits_1_and_report_can_go_elsewhere(self, tmp_path):
        write(tmp_path / "snapshots" / "2026-12-05", table(100))
        cand = write(tmp_path / "snapshots" / "2026-12-12", table(50))
        report_path = tmp_path / "report.json"
        with pytest.raises(SystemExit) as e:
            validate_crocolake.main([str(cand), "--db-type", "PHY",
                                     "--report", str(report_path)])
        assert e.value.code == 1
        assert json.loads(report_path.read_text())["result"] == "fail"
        assert not (cand / validate.REPORT_FILE).exists()

    def test_override_and_no_report(self, tmp_path):
        write(tmp_path / "snapshots" / "2026-12-05", table(100))
        cand = write(tmp_path / "snapshots" / "2026-12-12", table(50))
        with pytest.raises(SystemExit) as e:
            validate_crocolake.main([str(cand), "--db-type", "PHY", "--report", "-",
                                     "--override", "rows=checked by hand",
                                     "--override", "files=checked by hand"])
        assert e.value.code == 0
        assert not (cand / validate.REPORT_FILE).exists()

    def test_dataset_key_gives_folder_type_and_merged_datasets(self, tmp_path, monkeypatch):
        cfg = tmp_path / "cfg"
        cfg.mkdir()
        (cfg / "dask_cluster.yaml").write_text("{}\n")
        (cfg / "datasets.yaml").write_text(f"""
CROCOLAKE_PHY:
  db: CROCOLAKE
  db_type: PHY
  outdir_pq: {tmp_path}/merged/snapshots/${{RUN_DATE}}/
ARGO_PHY:
  db: ARGO
  db_type: PHY
  outdir_pq: {tmp_path}/argo/
  in_crocolake: true
SPOTS_PHY:
  db: SPOTS
  db_type: PHY
  outdir_pq: {tmp_path}/spots/
  in_crocolake: true
""")
        monkeypatch.setenv("CROCOLAKE_CONFIG_DIR", str(cfg))
        monkeypatch.setenv("CROCOLAKE_RUN_DATE", "2026-12-12")
        cand = write(tmp_path / "merged" / "snapshots" / "2026-12-12", table(db_name="ARGO"))
        with pytest.raises(SystemExit) as e:
            validate_crocolake.main(["--dataset", "CROCOLAKE_PHY", "--report", "-"])
        assert e.value.code == 1  # SPOTS is missing
        write(cand, table(db_name="SPOTS"), table(db_name="ARGO"))
        with pytest.raises(SystemExit) as e:
            validate_crocolake.main(["--dataset", "CROCOLAKE_PHY", "--report", "-"])
        assert e.value.code == 0

    def test_bad_override_is_a_usage_error(self, tmp_path):
        cand = write(tmp_path / "cand", table())
        with pytest.raises(SystemExit) as e:
            validate_crocolake.main([str(cand), "--db-type", "PHY", "--override", "rows"])
        assert e.value.code == 2
