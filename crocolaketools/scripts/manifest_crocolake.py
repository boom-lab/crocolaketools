#!/usr/bin/env python3

## @file manifest_crocolake.py
#
# Write <snapshot>/_MANIFEST.json. Installed as the manifest_crocolake
# console script.
#
## @date Fri 11 Dec 2026

##########################################################################
import argparse
import os
import sys

from crocolaketools import manifest
from crocolaketools.config import config_paths as cfgp
##########################################################################

def main(argv=None):
    parser = argparse.ArgumentParser(
        description=f"Write {manifest.MANIFEST_FILE} in a snapshot: package version, "
                    f"config hashes, the run's package list, inputs, content, "
                    f"validation result and job ids.")
    parser.add_argument("snapshot", nargs="?",
                        help="Snapshot folder (default with --dataset: its outdir_pq)")
    parser.add_argument("--dataset", metavar="KEY",
                        help="Key in datasets.yaml; adds the config, the inputs and, "
                             "for CROCOLAKE, the merged datasets")
    parser.add_argument("--env-file", metavar="PATH",
                        help=f"The run's package list (default: ${manifest.ENV_FILE_ENV_VAR})")
    parser.add_argument("--job-id", action="append", default=[], metavar="ID",
                        help="SLURM job id that made the snapshot (repeat for each; "
                             "default: $SLURM_JOB_ID)")
    cfgp.add_config_dir_argument(parser)
    args = parser.parse_args(argv)
    cfgp.apply_config_dir_argument(args)
    if not args.snapshot and not args.dataset:
        parser.error("give a snapshot folder or --dataset")

    job_ids = args.job_id or ([os.environ["SLURM_JOB_ID"]]
                              if os.environ.get("SLURM_JOB_ID") else [])
    try:
        snapshot = args.snapshot or cfgp.get_config_paths_field(args.dataset, "outdir_pq")
        data = manifest.build_manifest(snapshot, dataset=args.dataset,
                                       env_file=args.env_file, job_ids=job_ids)
        path = manifest.write_manifest(data, snapshot)
    except (cfgp.ConfigDirError, cfgp.RunDateError, KeyError, ValueError, OSError) as e:
        sys.exit(f"manifest_crocolake: {e}")
    print(f"Wrote {path}")

if __name__ == "__main__":
    main()
