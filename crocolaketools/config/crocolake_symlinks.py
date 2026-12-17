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

#: Key that says whether a dataset is linked into CrocoLake. Required, so
#: whoever adds a dataset decides; e.g. ARGO-GDAC sets it to false, since its
#: raw parquet would duplicate the ARGO (QC) dataset made from it.
IN_CROCOLAKE = "in_crocolake"

def linked_datasets(db_type: str) -> dict[str, tuple[str, Path]]:
    """Return {dataset key: (link name, outdir_pq)} for one db_type.

    Every dataset with outdir_pq must set in_crocolake to true or false,
    except CROCOLAKE, the merged output, which is never linked. The link name
    is db_codename, falling back to the basename of outdir_pq.
    """
    config_file = cfgp.get_config_paths_file()
    with open(config_file) as f:
        config = yaml.safe_load(f)
    links = {}
    for key, fields in config.items():
        if not isinstance(fields, dict) or "outdir_pq" not in fields:
            continue
        include = fields.get(IN_CROCOLAKE)
        if fields.get("db") == "CROCOLAKE":
            if include:
                raise ValueError(f"{key}.{IN_CROCOLAKE} is true in {config_file}; "
                                 f"CrocoLake cannot be linked into itself.")
            continue
        if not isinstance(include, bool):
            raise ValueError(f"{key}.{IN_CROCOLAKE} must be true or false in "
                             f"{config_file}, got {include!r}.")
        if fields.get("db_type") != db_type or not include:
            continue
        outdir = cfgp.resolve_config_path(fields["outdir_pq"])
        links[key] = (fields.get("db_codename") or outdir.name, outdir)
    return links

def generate_crocolake_symlinks(db_type: str) -> Path:
    """Replace the symlinks in CROCOLAKE_<db_type>.ln_path; return ln_path.

    Raises, removing nothing, if the config lists no dataset to link or if the
    outdir_pq of a dataset with in_crocolake: true does not exist: the merged
    product would silently lack that dataset.
    """
    ln_path = cfgp.get_config_paths_field("CROCOLAKE_" + db_type, "ln_path")
    links = linked_datasets(db_type)
    if not links:
        raise RuntimeError(
            f"No datasets with db_type {db_type} in {cfgp.get_config_paths_file()}. "
            f"Refusing to remove the existing symlinks in {ln_path}, since there "
            f"would be nothing to replace them with."
        )

    missing = [f"{key} ({outdir})" for key, (_, outdir) in links.items()
               if not outdir.is_dir()]
    if missing:
        raise FileNotFoundError(
            f"outdir_pq does not exist for {', '.join(missing)}, which "
            f"{cfgp.get_config_paths_file()} links into CrocoLake "
            f"(in_crocolake: true). Generate those datasets first, or set "
            f"in_crocolake: false. No symlinks were changed in {ln_path}."
        )

    ln_path.mkdir(parents=True, exist_ok=True)
    for entry in os.scandir(ln_path):
        if entry.is_symlink():
            os.unlink(entry.path)

    for link_name, outdir in links.values():
        print(f"Creating symlink for {link_name} in {ln_path} (points to: {outdir})")
        # trailing slash kept from the shell script this replaced
        os.symlink(str(outdir) + os.sep, ln_path / link_name)
    return ln_path
