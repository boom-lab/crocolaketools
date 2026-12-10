#!/usr/bin/env python3

## @file oleanderXBT2parquet.py
#
# Script to convert OleanderXBT NetCDF files to CROCOLAKE-compliant Parquet format
#
## @author David Nady <davidnady4yad@gmail.com>
## @date Wed 16 Jul 2025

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
from crocolaketools.converter.converterOleanderXBT import ConverterOleanderXBT

import functools
print = functools.partial(print, flush=True)
##########################################################################

def oleanderXBT2parquet(oleanderXBT_path=None, outdir_pqt=None, fname_pq=None, use_config_file=None):

    client = Client(**cfgp.get_config_cluster_db_dict("OLEANDER_XBT"))

    if not use_config_file:
        print("Using user-defined configuration")
        config = {
            'db': 'OleanderXBT',
            'db_type': 'PHY',
            'input_path': oleanderXBT_path,
            'outdir_pq': outdir_pqt,
            'outdir_schema': './schemas/OleanderXBT/',
            'fname_pq': fname_pq,
            'add_derived_vars': True,
            'overwrite': False,
        }
        ConverterPHY = ConverterOleanderXBT(config)

    else: # reads from file
        print("Using configuration from datasets.yaml")
        ConverterPHY = ConverterOleanderXBT(db_type='phy')
    print("Converting PHY files to parquet...")
    ConverterPHY.convert()
    print("PHY files converted to parquet.")
    del ConverterPHY
    print("done.")

    client.shutdown()

    return

##########################################################################
def main():
    parser = argparse.ArgumentParser(description='Script to convert OleanderXBT database to parquet')
    parser.add_argument('-i', help="Path to OleanderXBT data", required=False)
    parser.add_argument('-o', help="Destination path for parquet format database", required=False)
    parser.add_argument("-f", help="Basename for output files", required=False, default="demo_OLEANDERXBT.parquet")


    cfgp.add_config_argument(parser)
    cfgp.add_config_dir_argument(parser)
    args = parser.parse_args()

    cfgp.apply_config_dir_argument(args)
    # paths come from datasets.yaml unless -i is given
    use_config = cfgp.paths_from_config(parser, args, "-i", ["-o"])

    oleanderXBT2parquet(args.i, args.o, args.f, use_config)

##########################################################################
if __name__ == "__main__":
    print(datetime.now())
    print()
    main()
    print("oleanderXBT2parquet.py executed successfully")
    print()
    print(datetime.now())
    print(" ")