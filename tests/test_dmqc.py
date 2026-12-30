"""Delayed-mode compatibility for standardized observations."""
import dask.dataframe as dd
import pandas as pd
import pytest

from crocolaketools.converter.converter import Converter


@pytest.mark.parametrize("partitioned", [False, True])
def test_delayed_mode_requires_good_observations_and_valid_coordinates(partitioned):
    data = pd.DataFrame({
        "LATITUDE": [45, 45, 91, 45, 45, 45],
        "LONGITUDE": [10, 10, 10, None, 10, 10],
        "PSAL": [34, 34, 34, 34, -1, 34],
        "PSAL_QC": [1, 1, 1, 1, 1, 4],
        "DATA_MODE": list("DRDDDD"),
    })
    if partitioned:
        data = dd.from_pandas(data, npartitions=2)
    flagged = Converter.add_dmqc(data)
    if partitioned:
        flagged = flagged.compute()
    assert flagged.DMQC.tolist() == [1, 0, 0, 0, 0, 0]
    assert str(flagged.DMQC.dtype) == "uint8[pyarrow]"


def test_mixed_modes_and_unverified_sources():
    data = pd.DataFrame({
        "LATITUDE": 40, "LONGITUDE": -70,
        "TEMP": [15, 15, None], "TEMP_QC": 1,
        "PSAL": [35, None, None], "PSAL_QC": 2,
    })
    assert Converter.add_dmqc(data).DMQC.tolist() == [0, 0, 0]
    data["TEMP_DATA_MODE"] = "D"
    data["PSAL_DATA_MODE"] = "A"
    assert Converter.add_dmqc(data).DMQC.tolist() == [0, 1, 0]
