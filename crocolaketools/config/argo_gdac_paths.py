#!/usr/bin/env python3

## @file argo_gdac_paths.py
#
# Print the Argo GDAC mirror and parquet paths from datasets.yaml, one
# "VARIANT|input_path|outdir_pq" line per variant, for jobs and shell scripts.
# Installed as the crocolake_argo_gdac_paths console script.
#
## @date Thu 10 Dec 2026

##########################################################################
import argparse
import sys

from crocolaketools.config import config_paths as cfgp
##########################################################################

def argo_gdac_paths(variant: str) -> str:
    """Return "VARIANT|input_path|outdir_pq" for ARGO-GDAC_<variant>.

    Paths are absolute and normalised, with symlinks such as `current` kept.
    """
    key = "ARGO-GDAC_" + variant
    fields = cfgp.get_config_paths_db_dict(key) or {}
    paths = []
    for field in ("input_path", "outdir_pq"):
        if not fields.get(field):
            raise ValueError(f"{key}.{field} is not set in {cfgp.get_config_paths_file()}.")
        paths.append(str(cfgp.resolve_config_path(fields[field])))
    return "|".join([variant, *paths])

def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__ or "Print Argo GDAC paths")
    parser.add_argument("variants", nargs="*", default=["PHY", "BGC"],
                        help="Argo variants to print (default: PHY BGC)")
    cfgp.add_config_dir_argument(parser)
    args = parser.parse_args(argv)
    cfgp.apply_config_dir_argument(args)
    try:
        lines = [argo_gdac_paths(v) for v in args.variants]
    except (cfgp.ConfigDirError, KeyError, ValueError) as e:
        sys.exit(f"crocolake_argo_gdac_paths: {e}")
    print("\n".join(lines))

if __name__ == "__main__":
    main()
