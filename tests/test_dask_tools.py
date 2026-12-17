#!/usr/bin/env python3

## @file test_dask_tools.py
#
# Tests for the record of Argo files that fail on read (daskTools).
#
## @date Fri 11 Dec 2026

##########################################################################
import json
from pathlib import Path

import dask.dataframe as dd
import pytest

from crocolaketools.converter.converterArgoGDAC import (
    FAILED_READS_FILE, write_failed_reads)
from crocolaketools.converter.dask_tools import daskTools

GDAC_DAC_DIR = Path(__file__).parent / "fixtures" / "demo_ARGO_GDAC" / "GDAC" / "dac"
##########################################################################


@pytest.mark.parametrize("dask_client", ["TESTS"], indirect=True)
def test_unreadable_file_is_listed_and_the_rest_converted(dask_client, tmp_path):
    good = sorted(str(p) for p in GDAC_DAC_DIR.glob("*/*/*_prof.nc"))
    assert good
    bad = tmp_path / "broken_prof.nc"
    bad.write_bytes(b"not a netCDF file")
    flist = good + [str(bad)]

    out_dir = tmp_path / "out"
    tool = daskTools(db_type="PHY", out_dir=str(out_dir) + "/", flist=flist,
                     chunk=2)
    failed = tool.convert_to_parquet()

    assert failed == [str(bad)]
    assert tool.failed_list == [str(bad)]
    assert tool.failed_reads == [1] * len(good) + [0]

    reference_dir = tmp_path / "reference"
    daskTools(db_type="PHY", out_dir=str(reference_dir) + "/", flist=good,
              chunk=2).convert_to_parquet()
    assert len(dd.read_parquet(out_dir)) == len(dd.read_parquet(reference_dir))


@pytest.mark.parametrize("dask_client", ["TESTS"], indirect=True)
def test_no_failures_gives_an_empty_list(dask_client, tmp_path):
    flist = sorted(str(p) for p in GDAC_DAC_DIR.glob("*/*/*_prof.nc"))
    tool = daskTools(db_type="PHY", out_dir=str(tmp_path) + "/", flist=flist,
                     chunk=len(flist))
    assert tool.convert_to_parquet() == []
    assert tool.failed_reads == [1] * len(flist)


def test_write_failed_reads(tmp_path):
    path = write_failed_reads(tmp_path / "new", ["a.nc", "b.nc", "c.nc"], ["b.nc"])
    assert path == tmp_path / "new" / FAILED_READS_FILE
    assert json.loads(path.read_text()) == {
        "n_files": 3, "n_failed": 1, "failed": ["b.nc"]}
