#!/usr/bin/env python3

## @file validate_crocolake.py
#
# Check a snapshot before it is published. Installed as the
# validate_crocolake console script. Exit status 0: passed; 1: failed;
# 2: could not run.
#
## @date Fri 11 Dec 2026

##########################################################################
import argparse
import sys
from pathlib import Path

import pyarrow as pa

from crocolaketools import snapshots, validate
from crocolaketools.config import config_paths as cfgp
from crocolaketools.config.crocolake_symlinks import linked_datasets
from crocolaketools.converter.converter import DERIVED_VARS, crocolake_reference_schema
from crocolaketools.schemas import argo_schema
##########################################################################

def parse_args(argv):
    parser = argparse.ArgumentParser(
        description="Check a parquet snapshot against the packaged schema and "
                    "the previous snapshot. Exit status 0 if it passes, 1 if not.")
    parser.add_argument("candidate", nargs="?",
                        help="Snapshot folder (default with --dataset: its outdir_pq)")
    parser.add_argument("--dataset", metavar="KEY",
                        help="Key in datasets.yaml (e.g. ARGO_PHY, CROCOLAKE_BGC); "
                             "gives the folder, the type and, for CROCOLAKE, the "
                             "datasets the merged product must hold")
    parser.add_argument("--db-type", choices=["PHY", "BGC"],
                        help="Without --dataset: PHY or BGC")
    parser.add_argument("--argo-gdac", action="store_true",
                        help="Without --dataset: raw Argo GDAC parquet, checked "
                             "against the packaged Argo schema")
    parser.add_argument("--expect-dataset", action="append", default=[], metavar="DB_NAME",
                        help="Without --dataset: a DB_NAME the snapshot must hold "
                             "(repeat for each)")
    parser.add_argument("--previous", metavar="DIR",
                        help="Snapshot to compare with (default: the one current "
                             "points at, else the newest older dated snapshot)")
    tol = validate.Tolerances()
    parser.add_argument("--max-row-growth", type=float, default=tol.max_row_growth,
                        help="Largest row growth, fraction (default %(default)s)")
    parser.add_argument("--max-row-shrink", type=float, default=tol.max_row_shrink,
                        help="Largest row loss, fraction (default %(default)s)")
    parser.add_argument("--max-null-increase", type=float, default=tol.max_null_increase,
                        help="Largest increase of a null fraction (default %(default)s)")
    parser.add_argument("--max-bytes-change", type=float, default=tol.max_bytes_change,
                        help="Largest change of total size, fraction (default %(default)s)")
    parser.add_argument("--strict-ranges", action="store_true",
                        help="Fail on any value outside the physical ranges, also "
                             "those the previous snapshot already had")
    parser.add_argument("--override", action="append", default=[], metavar="CHECK=REASON",
                        help="Let the named check fail without failing the "
                             "validation; the reason goes in the report")
    parser.add_argument("--report", metavar="PATH",
                        help=f"Where to write the report (default: "
                             f"<candidate>/{validate.REPORT_FILE}; '-' for none)")
    cfgp.add_config_dir_argument(parser)
    return parser, parser.parse_args(argv)

def expected_merged(db_type):
    """DB_NAME of every dataset linked into CrocoLake <db_type>."""
    return sorted({cfgp.get_config_paths_db_dict(key)["db"]
                   for key in linked_datasets(db_type)})

def main(argv=None):
    parser, args = parse_args(argv)
    cfgp.apply_config_dir_argument(args)

    overrides = {}
    for item in args.override:
        name, sep, reason = item.partition("=")
        if not sep or not reason.strip():
            parser.error(f"--override needs CHECK=REASON, got {item!r}")
        overrides[name.strip()] = reason.strip()

    try:
        expected = list(args.expect_dataset)
        if args.dataset:
            fields = cfgp.get_config_paths_db_dict(args.dataset)
            db_type = fields["db_type"].upper()
            exact = fields.get("db") == "ARGO-GDAC"
            candidate = args.candidate or cfgp.get_config_paths_field(args.dataset, "outdir_pq")
            if fields.get("db") == "CROCOLAKE":
                expected += expected_merged(db_type)
        else:
            if not args.candidate or not args.db_type:
                parser.error("give --dataset, or a snapshot folder and --db-type")
            db_type, exact, candidate = args.db_type, args.argo_gdac, args.candidate
        if exact:
            reference = argo_schema(db_type)
        else:
            reference = crocolake_reference_schema(db_type)
            for name in DERIVED_VARS:
                if name not in reference.names:
                    reference = reference.append(pa.field(name, pa.float32()))

        tolerances = validate.Tolerances(
            max_row_growth=args.max_row_growth, max_row_shrink=args.max_row_shrink,
            max_null_increase=args.max_null_increase,
            max_bytes_change=args.max_bytes_change, strict_ranges=args.strict_ranges)
        report = validate.validate(candidate, reference, exact, previous=args.previous,
                                   expected_datasets=expected, tolerances=tolerances,
                                   overrides=overrides)
        if args.report != "-":
            path = args.report or Path(candidate) / validate.REPORT_FILE
            validate.write_report(report, path)
    except (cfgp.ConfigDirError, cfgp.RunDateError, snapshots.SnapshotError,
            KeyError, ValueError, OSError) as e:
        print(f"validate_crocolake: {e}", file=sys.stderr)
        sys.exit(2)

    for c in report["checks"]:
        print(f"{c['status'].upper():10s} {c['name']}: {c['detail']}")
    print(f"{report['result'].upper()}: {report['candidate']}"
          + (f" (compared with {report['previous']})" if report["previous"] else
             " (no previous snapshot)"))
    sys.exit(0 if report["result"] == "pass" else 1)

if __name__ == "__main__":
    main()
