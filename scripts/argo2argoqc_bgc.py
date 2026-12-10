#!/usr/bin/env python3

## @file glodap2parquet.py
#
#
## @author Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Wed 30 Oct 2024

##########################################################################
from datetime import datetime
from warnings import simplefilter
from dask.distributed import Client
import pandas as pd
import argparse
# ignore pandas "educational" performance warnings
simplefilter(action="ignore", category=pd.errors.PerformanceWarning)
from crocolaketools.config import config_paths as cfgp
from crocolaketools.converter.converterArgoQC import ConverterArgoQC
##########################################################################

def argo2argoqc_bgc(argo_bgc_path,outdir_bgc_pqt,fname_pq,use_config_file):
    """Subset ARGO to QC-ed only data"""

    # Set up config dask cluster from config file
    client = Client(**cfgp.get_config_cluster_db_dict("ARGO-QC_BGC"))

    print("Client dashboard address: ", client.dashboard_link)
    print(client.scheduler.address)

    if not use_config_file:
        if argo_path is None:
            raise ValueError("Path to ARGO data is required")
        if outdir_pqt is None:
            raise ValueError("Output path is required")

        print("Using user-defined configuration")
        config = {
            'db': 'ARGO',
            'db_type': 'BGC',
            'input_path': argo_path,
            'outdir_pq': outdir_pqt,
            'outdir_schema': './schemas/ARGO/',
            'fname_pq': fname_pq,
            'add_derived_vars': True,
            'overwrite': False,
        }
        ConverterBGC = ConverterArgoQC(config)

    else: # reads from file
        print("Using configuration from datasets.yaml")
        ConverterBGC = ConverterArgoQC(db_type='bgc')

    ConverterBGC.convert()

    client.shutdown()

#------------------------------------------------------------------------------#
def main():
    parser = argparse.ArgumentParser(description='Script to convert ARGO BGC database to QC-ed only data')
    parser.add_argument('-i', help="Path to bgc Argo parquet database", required=False)
    parser.add_argument('-o', help="Destination path for best-quality bgc Argo parquet database", required=False)
    parser.add_argument('-f', help="Basename for output files", required=False, default="1002_BGC_ARGO-QC-DEV")


    cfgp.add_config_argument(parser)
    cfgp.add_config_dir_argument(parser)
    args = parser.parse_args()

    cfgp.apply_config_dir_argument(args)
    # paths come from datasets.yaml unless -i is given
    use_config = cfgp.paths_from_config(parser, args, "-i", ["-o"])

    argo2argoqc_bgc(args.i,args.o,args.f,use_config)

##########################################################################

if __name__ == "__main__":
    print(datetime.now())
    print()
    main()
    print("argo2argoqc_bgc.py executed successfully")
    print()
    print(datetime.now())
    print(" ")
