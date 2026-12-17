#!/usr/bin/env python3

## @file publish_crocolake.py
#
# Point a dataset's `current` link at a snapshot. Installed as the
# publish_crocolake console script.
#
## @date Fri 11 Dec 2026

##########################################################################
import argparse
import sys

from crocolaketools import snapshots
from crocolaketools.config import config_paths as cfgp
##########################################################################

def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Point <dataset>/current at <dataset>/snapshots/<date>. "
                    "Validate the snapshot first: this does not check its content.")
    where = parser.add_mutually_exclusive_group(required=True)
    where.add_argument("snapshot", nargs="?",
                       help="Snapshot folder, <dataset>/snapshots/<YYYY-MM-DD>")
    where.add_argument("--dataset", metavar="KEY",
                       help="Key in datasets.yaml (e.g. ARGO_PHY); the snapshot is "
                            "its outdir_pq, with ${RUN_DATE} from CROCOLAKE_RUN_DATE")
    cfgp.add_config_dir_argument(parser)
    args = parser.parse_args(argv)
    cfgp.apply_config_dir_argument(args)

    try:
        if args.dataset:
            snapshot = cfgp.get_config_paths_field(args.dataset, "outdir_pq")
        else:
            snapshot = args.snapshot
        root = snapshots.dataset_root(snapshot)
        previous = snapshots.publish(snapshot)
    except (snapshots.SnapshotError, cfgp.ConfigDirError, cfgp.RunDateError,
            KeyError, ValueError, OSError) as e:
        sys.exit(f"publish_crocolake: {e}")

    print(f"{root / snapshots.CURRENT}: {previous} -> "
          f"{snapshots.published_snapshot(root)}")

if __name__ == "__main__":
    main()
