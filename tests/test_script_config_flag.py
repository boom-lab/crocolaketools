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
    module = importlib.import_module(f"scripts.{script}")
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
