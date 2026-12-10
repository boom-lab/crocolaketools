#!/usr/bin/env python3

## @file crocolake_symlinks.py
#
# Rebuild the directory of symlinks that CrocoLakeLoader reads CrocoLake from.
#
## @date Thu 10 Dec 2026

##########################################################################
import os
from pathlib import Path

import yaml

from crocolaketools.config import config_paths as cfgp
##########################################################################

#: Datasets with these `db` values are never linked into CrocoLake: CROCOLAKE
#: is the merged output itself, ARGO-GDAC is the raw parquet that the ARGO
#: (QC) dataset is made from.
NOT_LINKED = ("CROCOLAKE", "ARGO-GDAC")

def linked_datasets(db_type: str) -> dict[str, tuple[str, Path]]:
    """Return {dataset key: (link name, outdir_pq)} for one db_type.

    The link name is db_codename, falling back to the basename of outdir_pq.
    """
    with open(cfgp.get_config_paths_file()) as f:
        config = yaml.safe_load(f)
    links = {}
    for key, fields in config.items():
        if not isinstance(fields, dict) or "outdir_pq" not in fields:
            continue
        if fields.get("db_type") != db_type or fields.get("db") in NOT_LINKED:
            continue
        outdir = cfgp.resolve_config_path(fields["outdir_pq"])
        links[key] = (fields.get("db_codename") or outdir.name, outdir)
    return links

def generate_crocolake_symlinks(db_type: str) -> Path:
    """Replace the symlinks in CROCOLAKE_<db_type>.ln_path; return ln_path.

    Datasets whose outdir_pq does not exist yet are skipped. Nothing is
    removed if the config lists no dataset to link.
    """
    ln_path = cfgp.get_config_paths_field("CROCOLAKE_" + db_type, "ln_path")
    links = linked_datasets(db_type)
    if not links:
        raise RuntimeError(
            f"No datasets with db_type {db_type} in {cfgp.get_config_paths_file()}. "
            f"Refusing to remove the existing symlinks in {ln_path}, since there "
            f"would be nothing to replace them with."
        )

    ln_path.mkdir(parents=True, exist_ok=True)
    for entry in os.scandir(ln_path):
        if entry.is_symlink():
            os.unlink(entry.path)

    for link_name, outdir in links.values():
        if not outdir.is_dir():
            print(f"Destination directory {outdir} does not exist. Skipping symlink "
                  f"creation. This usually happens if you have not generated this "
                  f"parquet dataset first.")
            continue
        print(f"Creating symlink for {link_name} in {ln_path} (points to: {outdir})")
        # trailing slash kept from the shell script this replaced
        os.symlink(str(outdir) + os.sep, ln_path / link_name)
    return ln_path
