"""Tests for crocolaketools/config/crocolake_symlinks.py."""

import os

import pytest

from crocolaketools.config import config_paths as cfgp
from crocolaketools.config.crocolake_symlinks import (
    generate_crocolake_symlinks, linked_datasets,
)


def _config_dir(tmp_path, datasets):
    """Config dir with CROCOLAKE_PHY plus the given {key: fields} entries."""
    cfg = tmp_path / "cfg"
    cfg.mkdir()
    lines = ["CROCOLAKE_PHY:", "  db: CROCOLAKE", "  db_type: PHY",
             "  outdir_pq: ../merged/", "  ln_path: ../links/"]
    for key, fields in datasets.items():
        lines.append(f"{key}:")
        lines += [f"  {k}: {v}" for k, v in fields.items()]
    (cfg / "datasets.yaml").write_text("\n".join(lines) + "\n")
    (cfg / "dask_cluster.yaml").write_text("{}\n")
    return cfg


@pytest.fixture
def site(tmp_path, monkeypatch):
    cfg = _config_dir(tmp_path, {
        "GLODAP_PHY": {"db": "GLODAP", "db_type": "PHY",
                       "outdir_pq": "../db/1101_PHY_GLODAP/current/",
                       "db_codename": "GLODAP", "in_crocolake": "true"},
        "SPOTS_PHY": {"db": "SPOTS", "db_type": "PHY", "outdir_pq": "../db/SPOTS_PHY/",
                      "in_crocolake": "true"},
        "SPOTS_BGC": {"db": "SPOTS", "db_type": "BGC", "outdir_pq": "../db/SPOTS_BGC/",
                      "in_crocolake": "true"},
        "ARGO-GDAC_PHY": {"db": "ARGO-GDAC", "db_type": "PHY",
                          "outdir_pq": "../db/demo_ARGO_GDAC_PHY/", "in_crocolake": "false"},
    })
    for d in ("1101_PHY_GLODAP/current", "SPOTS_PHY", "SPOTS_BGC", "demo_ARGO_GDAC_PHY"):
        (tmp_path / "db" / d).mkdir(parents=True)
    monkeypatch.setenv(cfgp.CONFIG_DIR_ENV_VAR, str(cfg))
    return tmp_path


def test_links_point_at_outdir_pq_under_codename_or_basename(site):
    ln_path = generate_crocolake_symlinks("PHY")
    assert ln_path == site / "links"
    links = {p.name: os.readlink(p) for p in ln_path.iterdir()}
    assert links == {
        "GLODAP": str(site / "db" / "1101_PHY_GLODAP" / "current") + "/",
        "SPOTS_PHY": str(site / "db" / "SPOTS_PHY") + "/",
    }


def test_only_datasets_with_in_crocolake_true_are_linked(site):
    """ARGO-GDAC_PHY sets it to false; CROCOLAKE_PHY is never linked."""
    assert set(linked_datasets("PHY")) == {"GLODAP_PHY", "SPOTS_PHY"}


@pytest.mark.parametrize("fields, error", [
    ({"db": "SPOTS", "db_type": "BGC", "outdir_pq": "../db/x/"}, "must be true or false"),
    ({"db": "SPOTS", "db_type": "BGC", "outdir_pq": "../db/x/", "in_crocolake": "yes please"},
     "must be true or false"),
    ({"db": "CROCOLAKE", "db_type": "BGC", "outdir_pq": "../db/x/", "in_crocolake": "true"},
     "cannot be linked into itself"),
])
def test_in_crocolake_is_validated_for_every_db_type(tmp_path, monkeypatch, fields, error):
    """A BGC entry without the key stops a PHY run too, before anything is removed."""
    monkeypatch.setenv(cfgp.CONFIG_DIR_ENV_VAR, str(_config_dir(tmp_path, {"BAD_BGC": fields})))
    with pytest.raises(ValueError, match=error):
        generate_crocolake_symlinks("PHY")


def test_old_links_are_replaced_and_other_files_kept(site):
    ln_path = site / "links"
    ln_path.mkdir()
    (ln_path / "STALE").symlink_to(site / "db" / "SPOTS_BGC")
    (ln_path / "README").write_text("keep me")
    generate_crocolake_symlinks("PHY")
    assert sorted(p.name for p in ln_path.iterdir()) == ["GLODAP", "README", "SPOTS_PHY"]


def test_nothing_is_removed_when_no_dataset_is_configured(tmp_path, monkeypatch):
    cfg = _config_dir(tmp_path, {})
    monkeypatch.setenv(cfgp.CONFIG_DIR_ENV_VAR, str(cfg))
    ln_path = tmp_path / "links"
    ln_path.mkdir()
    (ln_path / "KEEP").symlink_to(tmp_path)
    with pytest.raises(RuntimeError, match="Refusing to remove"):
        generate_crocolake_symlinks("PHY")
    assert (ln_path / "KEEP").is_symlink()


def test_ln_path_reached_through_a_symlink_is_kept(site):
    """With `current` as a symlink, only the links inside it are replaced."""
    snapshot = site / "snapshots" / "2026-12-10"
    snapshot.mkdir(parents=True)
    (site / "links").symlink_to(snapshot)
    generate_crocolake_symlinks("PHY")
    assert (site / "links").is_symlink()
    assert sorted(p.name for p in snapshot.iterdir()) == ["GLODAP", "SPOTS_PHY"]


def test_missing_dataset_raises_and_keeps_the_old_links(site, monkeypatch):
    (site / "missing").mkdir()
    cfg = _config_dir(site / "missing", {
        "GLODAP_PHY": {"db": "GLODAP", "db_type": "PHY",
                       "outdir_pq": f"{site}/db/1101_PHY_GLODAP/current/",
                       "db_codename": "GLODAP", "in_crocolake": "true"},
        "MISSING_PHY": {"db": "MISSING", "db_type": "PHY",
                        "outdir_pq": f"{site}/db/nope/", "in_crocolake": "true"},
    })
    monkeypatch.setenv(cfgp.CONFIG_DIR_ENV_VAR, str(cfg))
    ln_path = site / "missing" / "links"
    ln_path.mkdir(parents=True)
    (ln_path / "OLD").symlink_to(site / "db" / "SPOTS_PHY")
    with pytest.raises(FileNotFoundError, match="MISSING_PHY"):
        generate_crocolake_symlinks("PHY")
    assert [p.name for p in ln_path.iterdir()] == ["OLD"]
