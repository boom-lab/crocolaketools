"""Paths come from datasets.yaml by default; --config is accepted and ignored.

Each script's conversion or download function is replaced with a recorder, so
only the command-line handling in main() runs.
"""

import importlib
import sys
from pathlib import Path

import pytest

from crocolaketools.config import config_paths as cfgp

TEST_CONFIG_DIR = Path(__file__).parent / "config"

# script: (index of use_config_file among the positional arguments, output option)
CONVERTERS = {
    "argo2argoqc_phy": (3, "-o"),
    "argo2argoqc_bgc": (3, "-o"),
    "saildrones2parquet": (3, "-o"),
    "oleanderXBT2parquet": (3, "-o"),
    "spray2parquet": (3, "-o"),
    "glodap2parquet": (5, "--phy"),
    "spots2parquet": (5, "--bgc"),
}
DOWNLOADERS = {
    "download_glodap": "download_glodap",
    "download_saildrones": "download_saildrones",
    "download_spraygliders": "download_spraygliders",
    "download_oleanderXBT": "download_oleanderXBT",
    "download_ioos_gliders": "download_ioos_gliders",
}


def _run_main(monkeypatch, script, func_name, argv):
    module = importlib.import_module(f"crocolaketools.scripts.{script}")
    calls = []
    monkeypatch.setattr(module, func_name,
                        lambda *a, **k: calls.append((a, k)) or ([], []))
    monkeypatch.setenv(cfgp.CONFIG_DIR_ENV_VAR, str(TEST_CONFIG_DIR))
    monkeypatch.setattr(sys, "argv", [script, *argv])
    module.main()
    (call,) = calls
    return call


@pytest.mark.parametrize("script", CONVERTERS)
@pytest.mark.parametrize("argv, expected", [
    ([], True),
    (["--config"], True),
    (["-i", "/in"], False),
    (["-i", "/in", "--config"], False),
])
def test_converter_reads_datasets_yaml_unless_input_given(monkeypatch, script, argv, expected):
    index, _ = CONVERTERS[script]
    args, _ = _run_main(monkeypatch, script, script, argv)
    assert args[index] is expected


@pytest.mark.parametrize("script", CONVERTERS)
def test_converter_output_without_input_is_an_error(monkeypatch, script, capsys):
    _, output = CONVERTERS[script]
    with pytest.raises(SystemExit):
        _run_main(monkeypatch, script, script, [output, "/out"])
    assert f"{output} requires -i" in capsys.readouterr().err


@pytest.mark.parametrize("script", DOWNLOADERS)
def test_downloader_ignores_config_flag(monkeypatch, script):
    func = DOWNLOADERS[script]
    assert (_run_main(monkeypatch, script, func, ["--config"])
            == _run_main(monkeypatch, script, func, []))


def _run_argogdac2parquet(monkeypatch, argv):
    module = importlib.import_module("crocolaketools.scripts.argogdac2parquet")
    calls = []
    monkeypatch.setattr(module, "convert_variants", lambda *a: calls.append(a))
    monkeypatch.setenv(cfgp.CONFIG_DIR_ENV_VAR, str(TEST_CONFIG_DIR))
    monkeypatch.setattr(sys, "argv", ["argogdac2parquet", *argv])
    module.argogdac2parquet()
    return calls


def test_argogdac2parquet_reads_each_variant_from_datasets_yaml(monkeypatch):
    """Index files two levels above input_path, one call per variant."""
    gdac = (TEST_CONFIG_DIR.parent / "fixtures" / "demo_ARGO_GDAC").resolve()
    parquet = (TEST_CONFIG_DIR.parent / "fixtures" / "parquet").resolve()
    calls = _run_argogdac2parquet(monkeypatch, ["--download", "false", "--config"])
    assert calls == [
        (["PHY"], str(gdac), str(gdac / "GDAC" / "dac"),
         str(parquet / "demo_ARGO_GDAC_PHY"), "false", "true"),
        (["BGC"], str(gdac), str(gdac / "GDAC" / "dac"),
         str(parquet / "demo_ARGO_GDAC_BGC"), "false", "true"),
    ]


def test_argogdac2parquet_db_nc_switches_to_command_line_paths(monkeypatch):
    """As the 1011 SLURM jobs call it."""
    calls = _run_argogdac2parquet(monkeypatch, [
        "--db", "PHY", "--db_parquet", "/out", "--gdac_index", "/mirror", "--db_nc", "/mirror/GDAC/dac"])
    assert calls == [(["PHY"], "/mirror", "/mirror/GDAC/dac", "/out", "true", "true")]


def test_argogdac2parquet_output_without_db_nc_is_an_error(monkeypatch, capsys):
    with pytest.raises(SystemExit):
        _run_argogdac2parquet(monkeypatch, ["--db_parquet", "/out"])
    assert "--db_parquet requires --db_nc" in capsys.readouterr().err
