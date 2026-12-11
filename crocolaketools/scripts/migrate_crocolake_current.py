#!/usr/bin/env python3

## @file migrate_crocolake_current.py
#
# Convert a dataset's current/ folder to a link to a snapshot, or back.
# Installed as the migrate_crocolake_current console script.
#
## @date Fri 11 Dec 2026

##########################################################################
import argparse
import sys

from crocolaketools import snapshots
##########################################################################

def main(argv=None):
    parser = argparse.ArgumentParser(
        description="to-symlink: replace the folder <dataset>/current with a link "
                    "to a snapshot (needed once before publish_crocolake). "
                    "to-directory: replace the link with a copy of a snapshot "
                    "(rollback to v1.1.5, which writes into current/). "
                    "Prints the actions only, unless --apply is given.")
    parser.add_argument("direction", choices=["to-symlink", "to-directory"])
    parser.add_argument("datasets", nargs="+", metavar="DATASET",
                        help="Dataset folder(s), each holding current and snapshots/")
    parser.add_argument("--date", metavar="YYYY-MM-DD",
                        help="Snapshot to use. to-symlink default: the newest "
                             "snapshot with the same files as current/. "
                             "to-directory default: the one current points at")
    parser.add_argument("--apply", action="store_true",
                        help="Make the changes (default: print them only)")
    args = parser.parse_args(argv)

    migrate = (snapshots.migrate_to_symlink if args.direction == "to-symlink"
               else snapshots.migrate_to_directory)
    status = 0
    for root in args.datasets:
        try:
            actions = migrate(root, date=args.date, apply=args.apply)
        except (snapshots.SnapshotError, OSError) as e:
            print(f"{root}: ERROR: {e}", file=sys.stderr)
            status = 1
            continue
        for action in actions:
            print(f"{root}: {action}" + ("" if args.apply else " (dry run)"))
    sys.exit(status)

if __name__ == "__main__":
    main()
