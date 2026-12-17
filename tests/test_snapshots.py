#!/usr/bin/env python3

## @file test_snapshots.py
#
# Tests for crocolaketools/snapshots.py and the publish_crocolake and
# migrate_crocolake_current scripts.
#
## @date Fri 11 Dec 2026

##########################################################################
import os
from pathlib import Path

import pytest

from crocolaketools import snapshots
from crocolaketools.config import config_paths as cfgp
from crocolaketools.scripts import migrate_crocolake_current, publish_crocolake
##########################################################################


def make_snapshot(root: Path, date: str, files=("a_000.parquet", "a_001.parquet"),
                  content=b"x") -> Path:
    snap = root / "snapshots" / date
    snap.mkdir(parents=True)
    for name in files:
        (snap / name).write_bytes(content)
    return snap


class TestPublish:

    def test_first_publish_creates_a_relative_link(self, tmp_path):
        snap = make_snapshot(tmp_path, "2026-12-12")
        assert snapshots.publish(snap) is None
        current = tmp_path / "current"
        assert current.is_symlink()
        assert os.readlink(current) == "snapshots/2026-12-12"
        assert (current / "a_000.parquet").is_file()

    def test_publish_repoints_and_returns_the_previous_snapshot(self, tmp_path):
        old = make_snapshot(tmp_path, "2026-12-12")
        new = make_snapshot(tmp_path, "2026-12-19")
        snapshots.publish(old)
        assert snapshots.publish(new) == old
        assert snapshots.published_snapshot(tmp_path) == new
        assert old.is_dir()  # the previous snapshot is kept
        assert not list(tmp_path.glob(".current.tmp-*"))

    def test_refuses_when_current_is_a_folder(self, tmp_path):
        snap = make_snapshot(tmp_path, "2026-12-12")
        (tmp_path / "current").mkdir()
        with pytest.raises(snapshots.SnapshotError, match="Migrate it first"):
            snapshots.publish(snap)
        assert not (tmp_path / "current").is_symlink()

    def test_refuses_a_folder_outside_snapshots(self, tmp_path):
        folder = tmp_path / "other" / "2026-12-12"
        folder.mkdir(parents=True)
        (folder / "a.parquet").write_bytes(b"x")
        with pytest.raises(snapshots.SnapshotError, match="snapshots/"):
            snapshots.publish(folder)

    def test_refuses_a_name_that_is_not_a_date(self, tmp_path):
        snap = make_snapshot(tmp_path, "2026-11-06_pre-fill-value-fix")
        with pytest.raises(snapshots.SnapshotError, match="YYYY-MM-DD"):
            snapshots.publish(snap)

    def test_refuses_a_snapshot_without_parquet_files(self, tmp_path):
        snap = make_snapshot(tmp_path, "2026-12-12", files=("notes.txt",))
        with pytest.raises(snapshots.SnapshotError, match="no .parquet"):
            snapshots.publish(snap)
        assert not (tmp_path / "current").exists()

    def test_script_with_a_path(self, tmp_path, capsys):
        snap = make_snapshot(tmp_path, "2026-12-12")
        publish_crocolake.main([str(snap)])
        assert snapshots.published_snapshot(tmp_path) == snap
        assert "None ->" in capsys.readouterr().out

    def test_script_with_a_dataset_key(self, tmp_path, monkeypatch):
        config = tmp_path / "config"
        config.mkdir()
        (config / "dask_cluster.yaml").write_text("{}\n")
        (config / "datasets.yaml").write_text(
            f"ARGO_PHY:\n  outdir_pq: {tmp_path}/data/snapshots/${{RUN_DATE}}/\n")
        monkeypatch.setenv(cfgp.CONFIG_DIR_ENV_VAR, str(config))
        monkeypatch.setenv(cfgp.RUN_DATE_ENV_VAR, "2026-12-12")
        snap = make_snapshot(tmp_path / "data", "2026-12-12")
        publish_crocolake.main(["--dataset", "ARGO_PHY"])
        assert snapshots.published_snapshot(tmp_path / "data") == snap

    def test_script_fails_without_changing_current(self, tmp_path):
        snap = make_snapshot(tmp_path, "2026-12-12")
        (tmp_path / "current").mkdir()
        with pytest.raises(SystemExit) as e:
            publish_crocolake.main([str(snap)])
        assert "publish_crocolake:" in str(e.value.code)


class TestMigrateToSymlink:

    def test_matching_snapshot_becomes_the_target_and_current_is_kept(self, tmp_path):
        make_snapshot(tmp_path, "2026-12-05", content=b"old")
        make_snapshot(tmp_path, "2026-12-12")
        current = tmp_path / "current"
        current.mkdir()
        for name in ("a_000.parquet", "a_001.parquet"):
            (current / name).write_bytes(b"x")

        actions = snapshots.migrate_to_symlink(tmp_path, apply=True)
        assert actions[-1] == f"link {current} -> snapshots/2026-12-12"
        assert os.readlink(current) == "snapshots/2026-12-12"
        assert (tmp_path / "current.pre-migration" / "a_000.parquet").is_file()

    def test_dry_run_changes_nothing(self, tmp_path):
        make_snapshot(tmp_path, "2026-12-12")
        current = tmp_path / "current"
        current.mkdir()
        for name in ("a_000.parquet", "a_001.parquet"):
            (current / name).write_bytes(b"x")
        snapshots.migrate_to_symlink(tmp_path)
        assert current.is_dir() and not current.is_symlink()

    def test_no_matching_snapshot_needs_a_date(self, tmp_path):
        make_snapshot(tmp_path, "2026-12-12", content=b"different")
        current = tmp_path / "current"
        current.mkdir()
        (current / "a_000.parquet").write_bytes(b"x")
        with pytest.raises(snapshots.SnapshotError, match="give the date"):
            snapshots.migrate_to_symlink(tmp_path, apply=True)

    def test_date_without_snapshot_moves_current_there(self, tmp_path):
        current = tmp_path / "current"
        current.mkdir()
        (current / "a_000.parquet").write_bytes(b"x")
        snapshots.migrate_to_symlink(tmp_path, date="2026-12-12", apply=True)
        assert os.readlink(current) == "snapshots/2026-12-12"
        assert (tmp_path / "snapshots" / "2026-12-12" / "a_000.parquet").is_file()
        assert not (tmp_path / "current.pre-migration").exists()

    def test_date_with_different_snapshot_refuses(self, tmp_path):
        make_snapshot(tmp_path, "2026-12-12", content=b"different")
        current = tmp_path / "current"
        current.mkdir()
        (current / "a_000.parquet").write_bytes(b"x")
        with pytest.raises(snapshots.SnapshotError, match="not hold the same files"):
            snapshots.migrate_to_symlink(tmp_path, date="2026-12-12", apply=True)
        assert current.is_dir() and not current.is_symlink()

    def test_already_a_link_is_left_alone(self, tmp_path):
        snapshots.publish(make_snapshot(tmp_path, "2026-12-12"))
        actions = snapshots.migrate_to_symlink(tmp_path, apply=True)
        assert "nothing to do" in actions[0]


class TestMigrateToDirectory:

    def test_link_becomes_a_copy_of_its_target(self, tmp_path):
        snap = make_snapshot(tmp_path, "2026-12-12")
        snapshots.publish(snap)
        snapshots.migrate_to_directory(tmp_path, apply=True)
        current = tmp_path / "current"
        assert current.is_dir() and not current.is_symlink()
        assert sorted(p.name for p in current.iterdir()) == ["a_000.parquet", "a_001.parquet"]
        assert snap.is_dir()

    def test_date_picks_another_snapshot(self, tmp_path):
        make_snapshot(tmp_path, "2026-12-05", files=("old.parquet",))
        snapshots.publish(make_snapshot(tmp_path, "2026-12-12"))
        snapshots.migrate_to_directory(tmp_path, date="2026-12-05", apply=True)
        assert [p.name for p in (tmp_path / "current").iterdir()] == ["old.parquet"]

    def test_round_trip(self, tmp_path):
        snap = make_snapshot(tmp_path, "2026-12-12")
        snapshots.publish(snap)
        snapshots.migrate_to_directory(tmp_path, apply=True)
        snapshots.migrate_to_symlink(tmp_path, apply=True)
        assert snapshots.published_snapshot(tmp_path) == snap

    def test_script_reports_errors_per_dataset(self, tmp_path, capsys):
        good = tmp_path / "good"
        snapshots.publish(make_snapshot(good, "2026-12-12"))
        missing = tmp_path / "missing"
        missing.mkdir()
        with pytest.raises(SystemExit) as e:
            migrate_crocolake_current.main(["to-directory", str(good), str(missing), "--apply"])
        assert e.value.code == 1
        assert (good / "current").is_dir() and not (good / "current").is_symlink()
        assert "ERROR" in capsys.readouterr().err


class TestWritingThroughCurrent:

    def test_link_is_refused(self, tmp_path):
        snapshots.publish(make_snapshot(tmp_path, "2026-12-12"))
        for outdir in (tmp_path / "current", str(tmp_path / "current") + "/"):
            with pytest.raises(snapshots.SnapshotError, match="overwrite that snapshot"):
                snapshots.check_not_published_link(outdir)

    def test_folder_is_accepted(self, tmp_path):
        snapshots.check_not_published_link(make_snapshot(tmp_path, "2026-12-12"))
        snapshots.check_not_published_link(tmp_path / "not-yet-created")

    def test_link_to_another_folder_is_accepted(self, tmp_path):
        scratch = tmp_path / "scratch" / "out"
        scratch.mkdir(parents=True)
        (tmp_path / "outdir").symlink_to(scratch)
        snapshots.check_not_published_link(tmp_path / "outdir")
        snapshots.check_not_published_link(str(tmp_path / "outdir") + "/")

    def test_argo_gdac_converter_refuses_a_link(self, tmp_path):
        from crocolaketools.converter.converterArgoGDAC import ConverterArgoGDAC
        snapshots.publish(make_snapshot(tmp_path, "2026-12-12"))
        with pytest.raises(snapshots.SnapshotError):
            ConverterArgoGDAC.convert_dask_tools(
                [[], []], [[], []], ["PHY"], str(tmp_path / "current") + "/", str(tmp_path))
        assert sorted(p.name for p in (tmp_path / "current").iterdir()) == [
            "a_000.parquet", "a_001.parquet"]
