"""Parquet schemas shipped with the package.

Argo<PHY|BGC>_schema.metadata is the schema of the raw Argo GDAC parquet
(ARGO-GDAC_PHY/BGC). The test suite checks that it matches what
crocolaketools.converter.generate_schema produces.
"""

import importlib.resources
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


def schemas_dir() -> Path:
    """Return the directory holding the packaged schema files."""
    return Path(importlib.resources.files("crocolaketools.schemas"))


def argo_schema_path(db_type: str) -> Path:
    """Return the path of the packaged Argo PHY or BGC schema file."""
    db_type = db_type.upper()
    if db_type not in ("PHY", "BGC"):
        raise ValueError(f"db_type must be PHY or BGC, got {db_type!r}.")
    return schemas_dir() / f"Argo{db_type}_schema.metadata"


def argo_schema(db_type: str) -> pa.Schema:
    """Return the packaged Argo PHY or BGC schema."""
    return pq.read_schema(argo_schema_path(db_type))
