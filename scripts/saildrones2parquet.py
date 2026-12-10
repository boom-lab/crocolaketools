#!/usr/bin/env python3

## @file saildrones2parquet.py
#
# Script to convert Saildrone NetCDF files to CROCOLAKE-compliant Parquet format
#
## @author David Nady <davidnady4yad@gmail.com>
## @date Sat 18 Apr 2025

##########################################################################
import argparse
import os
from warnings import simplefilter
from datetime import datetime

import glob
import pandas as pd
# ignore pandas "educational" performance warnings
simplefilter(action="ignore", category=pd.errors.PerformanceWarning)
from dask.distributed import Client, Lock
from crocolaketools.config import config_paths as cfgp
from crocolaketools.converter.converterSaildrones import ConverterSaildrones

import functools
print = functools.partial(print, flush=True)
##########################################################################

def saildrones2parquet(saildrones_path=None, outdir_pqt=None, fname_pq=None, use_config_file=None):

    client = Client(**cfgp.get_config_cluster_db_dict("SAILDRONES"))

    if not use_config_file:
        print("Using user-defined configuration")
        config = {
            'db': 'Saildrones',
            'db_type': 'PHY',
            'input_path': saildrones_path,
            'outdir_pq': outdir_pqt,
            'outdir_schema': './schemas/Saildrones/',
            'fname_pq': fname_pq,
            'add_derived_vars': True,
            'overwrite': False,
            'tmp_path': './tmp_saildrones/',
        }
        ConverterPHY = ConverterSaildrones(config)

    else: # reads from file
        print("Using configuration from datasets.yaml")
        ConverterPHY = ConverterSaildrones(db_type='phy')
    print("Converting PHY files to parquet...")
    ConverterPHY.convert()
    print("PHY files converted to parquet.")
    del ConverterPHY
    print("done.")

    print("Working on BGC files...")

    # Restarting the server forces dask to free the memory
    client.shutdown()
    client = Client(**cfgp.get_config_cluster_db_dict("SAILDRONES"))

    if not use_config_file:
        print("Using user-defined configuration")
        config = {
            'db': 'Saildrones',
            'db_type': 'BGC',
            'input_path': saildrones_path,
            'outdir_pq': outdir_pqt,
            'outdir_schema': './schemas/Saildrones/',
            'fname_pq': fname_pq,
            'add_derived_vars': True,
            'overwrite': False,
            'tmp_path': './tmp_saildrones/',
        }
        ConverterBGC = ConverterSaildrones(config)

    else: # reads from file
        print("Using configuration from datasets.yaml")
        ConverterBGC = ConverterSaildrones(db_type='bgc')

    print("Converting BGC files to parquet...")
    ConverterBGC.convert()
    print("BGC files converted to parquet.")
    del ConverterBGC
    print("done.")

    client.shutdown()

    return

##########################################################################
def main():
    parser = argparse.ArgumentParser(description='Script to convert Saildrones database to parquet')
    parser.add_argument('-i', help="Path to Saildrones data", required=False)
    parser.add_argument('-o', help="Destination path for parquet format database", required=False)
    parser.add_argument("-f", help="Basename for output files", required=False, default="demo_SAILDRONES.parquet")


    cfgp.add_config_argument(parser)
    cfgp.add_config_dir_argument(parser)
    args = parser.parse_args()

    cfgp.apply_config_dir_argument(args)
    # paths come from datasets.yaml unless -i is given
    use_config = cfgp.paths_from_config(parser, args, "-i", ["-o"])

    saildrones2parquet(args.i, args.o, args.f, use_config)

##########################################################################
if __name__ == "__main__":
    print(datetime.now())
    print()
    main()
    print("saildrones2parquet.py executed successfully")
    print()
    print(datetime.now())
    print(" ")