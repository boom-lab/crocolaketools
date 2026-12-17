#!/usr/bin/env python3

## @file manifest.py
#
# _MANIFEST.json: which code, configuration and inputs made a snapshot,
# and what it holds, without reading the logs.
#
# The name starts with an underscore because pandas and pyarrow read every
# other file in a folder as parquet, and fail on a JSON file.
#
## @date Fri 11 Dec 2026

##########################################################################
import datetime
import hashlib
import importlib.metadata
import json
import os
import subprocess
from pathlib import Path
from typing import Optional, Union

import crocolaketools
from crocolaketools import validate
from crocolaketools.config import config_paths as cfgp
from crocolaketools.config.crocolake_symlinks import linked_datasets
from crocolaketools.converter.converterArgoGDAC import FAILED_READS_FILE
##########################################################################

MANIFEST_FILE = "_MANIFEST.json"
MANIFEST_VERSION = 1

#: Environment variable naming the run's package list (conda list), which the
#: driver writes once per run.
ENV_FILE_ENV_VAR = "CROCOLAKE_ENV_FILE"

#: GDAC index files, in the folder above GDAC/dac/.
GDAC_INDEX_FILES = ("ar_index_global_prof.txt", "argo_synthetic-profile_index.txt")

def sha256(path: Union[str, Path]) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()

def _file_entry(path: Path, with_hash: bool = True) -> dict:
    stat = path.stat()
    entry = {"path": str(path), "bytes": stat.st_size,
             "mtime": datetime.datetime.fromtimestamp(
                 stat.st_mtime, datetime.timezone.utc).isoformat(timespec="seconds")}
    if with_hash:
        entry["sha256"] = sha256(path)
    return entry

def _read_json(path: Path) -> Optional[dict]:
    try:
        return json.loads(path.read_text())
    except FileNotFoundError:
        return None

def package_info() -> dict:
    """Version of crocolaketools and, for a git checkout (editable install),
    its commit and whether it had uncommitted changes."""
    info = {"version": importlib.metadata.version("crocolaketools"),
            "path": str(Path(crocolaketools.__file__).parent)}
    repo = Path(crocolaketools.__file__).parent.parent
    if (repo / ".git").exists():
        def git(*args):
            return subprocess.run(["git", *args], cwd=repo, capture_output=True,
                                  text=True, check=True).stdout.strip()
        try:
            info["git_commit"] = git("rev-parse", "HEAD")
            info["git_dirty"] = git("status", "--porcelain") != ""
        except (OSError, subprocess.CalledProcessError):
            pass
    return info

def config_info() -> dict:
    config_dir = cfgp.get_config_path()
    return {"dir": str(config_dir),
            **{name: {"sha256": sha256(config_dir / name)}
               for name in cfgp.REQUIRED_CONFIG_FILES}}

def gdac_index_info(gdac_root: Path) -> list:
    """The GDAC index files the run used, with their 'Date of update'."""
    entries = []
    for name in GDAC_INDEX_FILES:
        path = gdac_root / name
        if not path.is_file():
            continue
        entry = _file_entry(path)
        with open(path, errors="replace") as f:
            for line in f:
                if not line.startswith("#"):
                    break
                key, _, value = line[1:].partition(":")
                if key.strip() == "Date of update":
                    entry["date_of_update"] = value.strip()
        entries.append(entry)
    return entries

def upstream_info(dataset: str) -> Optional[dict]:
    """The input of dataset: its configured path and the folder that path led
    to at the time (e.g. 1011's current -> snapshots/2026-12-12)."""
    fields = cfgp.get_config_paths_db_dict(dataset)
    if not fields.get("input_path"):
        return None
    input_path = cfgp.resolve_config_path(fields["input_path"])
    return {"input_path": str(input_path), "resolved": os.path.realpath(input_path)}

def merged_info(db_type: str) -> list:
    """Each dataset linked into CrocoLake <db_type>, and the snapshot it was."""
    return [{"dataset": key, "link": link, "outdir_pq": str(outdir),
             "resolved": os.path.realpath(outdir)}
            for key, (link, outdir) in sorted(linked_datasets(db_type).items())]

def build_manifest(snapshot: Union[str, Path], dataset: Optional[str] = None,
                   env_file: Optional[Union[str, Path]] = None,
                   job_ids: Optional[list] = None) -> dict:
    """Describe snapshot. dataset is its key in datasets.yaml, which adds the
    configuration, the inputs and, for CROCOLAKE, the merged datasets."""
    snapshot = Path(os.path.abspath(snapshot))
    report = _read_json(snapshot / validate.REPORT_FILE)
    if report is not None:
        content = {k: report[k] for k in ("rows", "files", "bytes")}
    else:
        summary = validate.summarize(snapshot)
        content = {"rows": summary.rows, "files": summary.files, "bytes": summary.bytes}

    manifest = {
        "manifest_version": MANIFEST_VERSION,
        "created": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
        "snapshot": str(snapshot),
        "run_date": os.environ.get(cfgp.RUN_DATE_ENV_VAR) or None,
        "dataset": dataset,
        "crocolaketools": package_info(),
        "content": content,
        "validation": None if report is None else {
            "result": report["result"], "time": report["time"],
            "previous": report["previous"], "overrides": report["overrides"],
            "failed_checks": [c["name"] for c in report["checks"]
                              if c["status"] in ("fail", "overridden")],
        },
        "jobs": job_ids or [],
    }

    env_file = env_file or os.environ.get(ENV_FILE_ENV_VAR)
    manifest["env"] = _file_entry(Path(env_file)) if env_file else None

    failed = _read_json(snapshot / FAILED_READS_FILE)
    if failed is not None:
        manifest["failed_reads"] = {"n_files": failed["n_files"],
                                    "n_failed": failed["n_failed"],
                                    "list": FAILED_READS_FILE}

    if dataset is not None:
        fields = cfgp.get_config_paths_db_dict(dataset)
        manifest["config"] = config_info()
        if fields.get("db") == "CROCOLAKE":
            manifest["merged_datasets"] = merged_info(fields["db_type"].upper())
        else:
            manifest["upstream"] = upstream_info(dataset)
        if fields.get("db") == "ARGO-GDAC" and fields.get("input_path"):
            # index files sit two levels above GDAC/dac/
            gdac_root = cfgp.resolve_config_path(fields["input_path"]).parent.parent
            manifest["gdac_index"] = gdac_index_info(gdac_root)
    return manifest

def write_manifest(manifest: dict, snapshot: Union[str, Path]) -> Path:
    path = Path(snapshot) / MANIFEST_FILE
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(manifest, indent=2) + "\n")
    os.replace(tmp, path)
    return path
