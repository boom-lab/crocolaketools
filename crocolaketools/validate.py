#!/usr/bin/env python3

## @file validate.py
#
# Checks a parquet snapshot before it is published: schema, rows, nulls,
# value ranges, merged datasets, files and bytes. Most checks compare the
# candidate with the previous snapshot of the same dataset.
#
# Everything is read from the parquet footers (row counts and column
# statistics), so a check of a 25 GB snapshot takes seconds. Only DB_NAME is
# read from the data, and only for row groups holding more than one dataset.
#
## @date Fri 11 Dec 2026

##########################################################################
import datetime
import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional, Union

import pyarrow as pa
import pyarrow.parquet as pq

from crocolaketools import snapshots
##########################################################################

#: Name of the report written next to the data; the underscore keeps parquet
#: readers from taking it for data.
REPORT_FILE = "_validation.json"

#: Physical limits checked on these columns, when present.
RANGES = {
    "LATITUDE": (-90.0, 90.0),
    "LONGITUDE": (-180.0, 180.0),
    "PRES": (0.0, 11000.0),
    "TEMP": (-2.5, 40.0),
    "PSAL": (0.0, 45.0),
}

#: Argo reference table 2: QC flags are 0 to 9.
QC_FLAG_RANGE = (0, 9)

@dataclass
class Tolerances:
    """Limits of the change from the previous snapshot."""
    #: largest row growth, as a fraction (0.10 = +10%)
    max_row_growth: float = 0.10
    #: largest row loss, as a fraction; PROD lost up to 0.98% between two
    #: runs in Oct-Dec 2026 (1003_BGC, Nov 8)
    max_row_shrink: float = 0.02
    #: largest increase of a column's null fraction (0.05 = 5 points)
    max_null_increase: float = 0.05
    #: largest change of the total size, as a fraction
    max_bytes_change: float = 0.25
    #: fail on any value outside RANGES, even one the previous snapshot had
    strict_ranges: bool = False

@dataclass
class Summary:
    """What the footers of a snapshot say."""
    path: Path
    files: int = 0
    bytes: int = 0
    rows: int = 0
    schema: Optional[pa.Schema] = None
    #: column -> [null count, min, max]; min/max None without statistics
    columns: dict = field(default_factory=dict)
    db_names: set = field(default_factory=set)
    #: files whose footer could not be read
    unreadable: list = field(default_factory=list)

    def null_fraction(self, column: str) -> float:
        return self.columns[column][0] / self.rows if self.rows else 0.0

@dataclass
class Check:
    name: str
    status: str  # pass, fail, overridden, skipped
    detail: str

    def to_dict(self):
        return {"name": self.name, "status": self.status, "detail": self.detail}

def summarize(folder: Union[str, Path]) -> Summary:
    """Read the footers of every *.parquet file in folder (not recursive)."""
    folder = Path(folder)
    summary = Summary(path=folder)
    files = sorted(folder.glob("*.parquet"))
    summary.files = len(files)
    for f in files:
        summary.bytes += f.stat().st_size
        try:
            pfile = pq.ParquetFile(f)
        except (pa.ArrowException, OSError) as e:
            summary.unreadable.append(f"{f.name}: {e}")
            continue
        meta = pfile.metadata
        schema = pfile.schema_arrow
        if summary.schema is None:
            summary.schema = schema
        elif not schema.equals(summary.schema):
            raise ValueError(f"{f} has a different schema from the other files in {folder}.")
        names = schema.names
        summary.rows += meta.num_rows
        for i in range(meta.num_row_groups):
            rg = meta.row_group(i)
            for c, name in enumerate(names):
                col = summary.columns.setdefault(name, [0, None, None])
                stats = rg.column(c).statistics
                if stats is None:
                    # no statistics: read this column of this row group
                    arr = pfile.read_row_group(i, columns=[name]).column(0)
                    col[0] += arr.null_count
                    lo, hi = _min_max(arr)
                else:
                    col[0] += stats.null_count
                    lo, hi = (stats.min, stats.max) if stats.has_min_max else (None, None)
                if lo is not None:
                    col[1] = lo if col[1] is None else min(col[1], lo)
                    col[2] = hi if col[2] is None else max(col[2], hi)
                if name == "DB_NAME":
                    if stats is not None and stats.has_min_max and stats.min == stats.max:
                        summary.db_names.add(stats.min)
                    elif rg.num_rows > stats_null_count(stats):
                        values = pfile.read_row_group(i, columns=["DB_NAME"]).column(0)
                        summary.db_names.update(
                            v for v in values.unique().to_pylist() if v is not None)
    return summary

def stats_null_count(stats) -> int:
    return 0 if stats is None else stats.null_count

def _min_max(arr):
    import pyarrow.compute as pc
    if arr.null_count == len(arr):
        return None, None
    mm = pc.min_max(arr)
    return mm["min"].as_py(), mm["max"].as_py()

def previous_snapshot(candidate: Union[str, Path]) -> Optional[Path]:
    """Return the snapshot to compare candidate with.

    The one `current` points at, if that is not the candidate itself;
    otherwise the newest dated snapshot older than the candidate.
    """
    candidate = Path(os.path.abspath(candidate))
    try:
        root = snapshots.dataset_root(candidate)
    except snapshots.SnapshotError:
        return None
    published = snapshots.published_snapshot(root)
    if published is not None and published != Path(os.path.realpath(candidate)):
        return published
    older = [s for s in snapshots.dated_snapshots(root) if s.name < candidate.name]
    return older[-1] if older else None

def _columns(schema: pa.Schema) -> list:
    return [(f.name, str(f.type)) for f in schema]

def check_schema(cand: Summary, prev: Optional[Summary],
                 reference: pa.Schema, exact: bool) -> list:
    """exact: the schema must equal reference (raw Argo). Otherwise each
    column must be in reference with the same type, and the columns must be
    those of the previous snapshot."""
    checks = []
    got = _columns(cand.schema)
    if exact:
        ok = got == _columns(reference)
        detail = "equals the packaged schema" if ok else (
            f"differs from the packaged schema: only in snapshot "
            f"{sorted(set(got) - set(_columns(reference)))}, only in packaged "
            f"{sorted(set(_columns(reference)) - set(got))}")
        checks.append(Check("schema", "pass" if ok else "fail", detail))
    else:
        ref = dict(_columns(reference))
        unknown = [n for n, _ in got if n not in ref]
        wrong = [f"{n}: {t} (expected {ref[n]})" for n, t in got if n in ref and ref[n] != t]
        ok = not unknown and not wrong
        detail = "every column is in the CrocoLake schema with its type" if ok else (
            f"not in the CrocoLake schema: {unknown}; wrong type: {wrong}")
        checks.append(Check("schema", "pass" if ok else "fail", detail))
    if prev is not None:
        before = _columns(prev.schema)
        ok = sorted(got) == sorted(before)
        detail = "same columns and types as the previous snapshot" if ok else (
            f"added {sorted(set(got) - set(before))}, removed "
            f"{sorted(set(before) - set(got))}")
        checks.append(Check("schema_vs_previous", "pass" if ok else "fail", detail))
    return checks

def check_rows(cand: Summary, prev: Optional[Summary], tol: Tolerances) -> Check:
    if cand.rows == 0:
        return Check("rows", "fail", "no rows")
    if prev is None or prev.rows == 0:
        return Check("rows", "skipped", f"{cand.rows} rows; no previous snapshot to compare with")
    change = (cand.rows - prev.rows) / prev.rows
    detail = f"{prev.rows} -> {cand.rows} ({change:+.3%})"
    if change > tol.max_row_growth:
        return Check("rows", "fail", f"{detail}; more than +{tol.max_row_growth:.1%}")
    if -change > tol.max_row_shrink:
        return Check("rows", "fail", f"{detail}; shrank by more than {tol.max_row_shrink:.1%}")
    return Check("rows", "pass", detail)

def check_nulls(cand: Summary, prev: Optional[Summary], tol: Tolerances) -> Check:
    if prev is None:
        return Check("nulls", "skipped", "no previous snapshot to compare with")
    worse = []
    for name in cand.columns:
        if name not in prev.columns:
            continue
        increase = cand.null_fraction(name) - prev.null_fraction(name)
        if increase > tol.max_null_increase:
            worse.append(f"{name}: {prev.null_fraction(name):.4f} -> "
                         f"{cand.null_fraction(name):.4f}")
    if worse:
        return Check("nulls", "fail",
                     f"null fraction up by more than {tol.max_null_increase}: {worse}")
    return Check("nulls", "pass",
                 f"no null fraction up by more than {tol.max_null_increase}")

def check_ranges(cand: Summary, prev: Optional[Summary], tol: Tolerances) -> Check:
    """Values outside RANGES fail, unless the previous snapshot already went
    as far (strict_ranges off): existing outliers do not block a run, new or
    worse ones do. QC flags must always be within QC_FLAG_RANGE."""
    failures, known = [], []
    for name, (lo, hi) in RANGES.items():
        if name not in cand.columns or cand.columns[name][1] is None:
            continue
        cmin, cmax = cand.columns[name][1], cand.columns[name][2]
        if lo <= cmin and cmax <= hi:
            continue
        pmin = pmax = None
        if prev is not None and name in prev.columns:
            pmin, pmax = prev.columns[name][1], prev.columns[name][2]
        no_worse = (pmin is not None
                    and cmin >= min(lo, pmin) and cmax <= max(hi, pmax))
        text = f"{name} [{cmin}, {cmax}] outside [{lo}, {hi}]"
        if no_worse and not tol.strict_ranges:
            known.append(f"{text}, as in the previous snapshot [{pmin}, {pmax}]")
        else:
            failures.append(text + ("" if pmin is None else
                                    f", previous snapshot [{pmin}, {pmax}]"))
    qlo, qhi = QC_FLAG_RANGE
    for name, (_, cmin, cmax) in cand.columns.items():
        if name.endswith("_QC") and cmin is not None and not (qlo <= cmin and cmax <= qhi):
            failures.append(f"{name} [{cmin}, {cmax}] outside [{qlo}, {qhi}]")
    if failures:
        return Check("ranges", "fail", "; ".join(failures + known))
    if known:
        return Check("ranges", "pass", "no new outliers; " + "; ".join(known))
    return Check("ranges", "pass", "all values within range")

def check_merged(cand: Summary, expected: list) -> Check:
    missing = sorted(set(expected) - cand.db_names)
    found = sorted(cand.db_names)
    if missing:
        return Check("merged_datasets", "fail", f"missing {missing}; found {found}")
    return Check("merged_datasets", "pass", f"found {found}")

def check_files(cand: Summary, prev: Optional[Summary], tol: Tolerances) -> Check:
    detail = f"{cand.files} files, {cand.bytes} bytes"
    if cand.files == 0:
        return Check("files", "fail", "no .parquet files")
    if cand.unreadable:
        return Check("files", "fail", f"{len(cand.unreadable)} unreadable: "
                                      f"{cand.unreadable[:5]}")
    if prev is None or prev.bytes == 0:
        return Check("files", "pass", detail)
    change = (cand.bytes - prev.bytes) / prev.bytes
    detail = (f"{prev.files} -> {cand.files} files, {prev.bytes} -> {cand.bytes} "
              f"bytes ({change:+.2%})")
    if abs(change) > tol.max_bytes_change:
        return Check("files", "fail", f"{detail}; size changed by more than "
                                      f"{tol.max_bytes_change:.0%}")
    return Check("files", "pass", detail)

def validate(candidate: Union[str, Path], reference: pa.Schema, exact_schema: bool,
             previous: Optional[Union[str, Path]] = None,
             expected_datasets: Optional[list] = None,
             tolerances: Optional[Tolerances] = None,
             overrides: Optional[dict] = None) -> dict:
    """Run the checks; return the report (see REPORT_FILE).

    previous          -- snapshot to compare with (default: previous_snapshot)
    expected_datasets -- DB_NAME values the candidate must hold (merged product)
    overrides         -- {check name: reason}; a failing check named here is
                         reported as overridden, with the reason, and does not
                         fail the validation
    """
    tol = tolerances or Tolerances()
    overrides = overrides or {}
    candidate = Path(os.path.abspath(candidate))
    if previous is None:
        previous = previous_snapshot(candidate)
    cand = summarize(candidate)
    if cand.files == 0 or cand.schema is None:
        checks = [check_files(cand, None, tol)]
        prev = None
    else:
        prev = summarize(previous) if previous is not None else None
        if prev is not None and prev.files == 0:
            prev = None
        checks = check_schema(cand, prev, reference, exact_schema)
        checks += [check_rows(cand, prev, tol), check_nulls(cand, prev, tol),
                   check_ranges(cand, prev, tol)]
        if expected_datasets:
            checks.append(check_merged(cand, expected_datasets))
        checks.append(check_files(cand, prev, tol))

    unknown = sorted(set(overrides) - {c.name for c in checks})
    if unknown:
        raise ValueError(f"Override for a check that did not run: {unknown}")
    applied = {}
    for c in checks:
        if c.status == "fail" and c.name in overrides:
            c.status = "overridden"
            c.detail += f" [override: {overrides[c.name]}]"
            applied[c.name] = overrides[c.name]

    return {
        "candidate": str(candidate),
        "previous": None if prev is None else str(prev.path),
        "time": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
        "result": "fail" if any(c.status == "fail" for c in checks) else "pass",
        "rows": cand.rows,
        "files": cand.files,
        "bytes": cand.bytes,
        "tolerances": tol.__dict__,
        "overrides": applied,
        "checks": [c.to_dict() for c in checks],
    }

def write_report(report: dict, path: Union[str, Path]) -> Path:
    path = Path(path)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(report, indent=2) + "\n")
    os.replace(tmp, path)
    return path
