#!/usr/bin/env python3

## @file main.py
#
#
## @author Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Tue 03 Sep 2024

##########################################################################
import sys
import argparse
import os
from pathlib import Path
from crocolaketools.config import config_paths as cfgp
from crocolaketools.downloader.downloaderArgoGDAC import DownloaderArgoGDAC
from crocolaketools.converter.converterArgoGDAC import ConverterArgoGDAC
import importlib.metadata
import time
##########################################################################

def gdac_index_path(input_path):
    """Return the folder holding the GDAC index files for a mirror's dac/ folder.

    The mirror layout is <root>/ for the index files and <root>/GDAC/dac/ for
    the profiles, so the index folder is two levels above input_path.
    """
    return Path(os.path.abspath(input_path)).parent.parent

def convert_variants(db, gdac_path, outdir_nc, outdir_parquet, download_dbs, convert_dbs):
    """Update and/or convert the Argo variants in db (["PHY"], ["BGC"] or both)."""
    if download_dbs.lower()=="true":
        dl_start_time = time.time()
        print("Updating the Argo databases...")
        print("Destination folder: " + outdir_nc)
        downloaderArgo = DownloaderArgoGDAC()
        flist_phy, flist_bgc, metadata_phy, metadata_bgc = downloaderArgo.argo_download(gdac_path, outdir_nc, db, False)
        dl_elapsed_time = time.time() - dl_start_time
        print("Download elapsed time: " + str(dl_elapsed_time))

    else:
        print("Retrieving list of files from the Argo database(s)...")
        print("Looking into folder: " + outdir_nc)
        flist_phy = []
        flist_bgc = []
        metadata_phy = []
        metadata_bgc = []

        if "PHY" in db:
            downloaderArgo = DownloaderArgoGDAC()
            flist_phy, _, metadata_phy, _ = downloaderArgo.argo_download(gdac_path, outdir_nc, ["PHY"], True)

        print("flist_phy: ")
        print(flist_phy)

        if "BGC" in db:
            downloaderArgo = DownloaderArgoGDAC()
            _, flist_bgc, _, metadata_bgc = downloaderArgo.argo_download(gdac_path, outdir_nc, ["BGC"], True)

    if convert_dbs.lower()=="true":
        conv_start_time = time.time()
        print("Converting the databases...")
        print("Destination folder: " + outdir_parquet)
        print("Files to convert (PHY): ")
        print(flist_phy)
        print("Files to convert (BGC): ")
        print(flist_bgc)

        ConverterArgoGDAC.convert_dask_tools(
            [flist_phy, flist_bgc],
            [metadata_phy, metadata_bgc],
            db,
            outdir_parquet,
            "./schemas/"
        )

        conv_elapsed_time = time.time() - conv_start_time
        print("Conversion elapsed time: " + str(conv_elapsed_time))


def argogdac2parquet():

    start_time = time.time()

    # Flush output line by line, so the SLURM logs follow progress
    sys.stdout.reconfigure(line_buffering=True)
    sys.stderr.reconfigure(line_buffering=True)

    parser = argparse.ArgumentParser(description='Package to create parquet copy of Argo databases.')
    parser.add_argument('--version', action='store_true', help="Show version and exit")

    parser.add_argument(
        "-d", "--download",
        type=str,
        default="true",
        help=" If true (default), the Argo databases are updated (see --db option to specify only one of them)"
    )

    parser.add_argument(
        "-c", "--convert",
        type=str,
        default="true",
        help=" If true (default), the Argo databases are converted to parquet (see --db option to specify only one of them)"
    )

    parser.add_argument(
        "--gdac_index",
        type=str,
        default=None,
        help=" Folder with the profiles index files (default: two levels above input_path in datasets.yaml; ./data/ with --db_nc)"
    )

    parser.add_argument(
        "--db_nc",
        type=str,
        default=None,
        help=" Root folder where databases will be downloaded to (default: input_path in datasets.yaml). Given, the paths come from these options instead of datasets.yaml"
    )

    parser.add_argument(
        "--db_parquet",
        type=str,
        default=None,
        help=" Folder where parquet database will be stored to (default: outdir_pq in datasets.yaml; ./data/parquet/ with --db_nc)"
    )

    parser.add_argument(
        "--db",
        type=str,
        default=None,
        help=" If not specified, bot Argo Core and BGC profiles are downloaded and/or converted. If 'phy' or 'bgc', only the Core or BGC profiles are downloaded and/or converted."
    )

    parser.add_argument(
        "--checktime",
        type=str,
        default="true",
        help=" If true, it downloads and replaces files only if the file on the server is newer than the one on disk."
    )

    cfgp.add_config_argument(parser)
    cfgp.add_config_dir_argument(parser)
    args = parser.parse_args()
    cfgp.apply_config_dir_argument(args)

    if args.version:
        version = importlib.metadata.version('crocolaketools')
        print(f"argo2parquet version: {version}")
        return

    db = args.db
    if db is None:
        db = ["PHY","BGC"]
    elif isinstance(db, str):
        db = [db.upper()]

    # paths come from datasets.yaml unless --db_nc is given
    if cfgp.paths_from_config(parser, args, "--db_nc", ["--gdac_index", "--db_parquet"]):
        print("Using configuration from datasets.yaml")
        for variant in db:
            key = "ARGO-GDAC_" + variant
            input_path = cfgp.get_config_paths_field(key, "input_path")
            outdir_parquet = cfgp.get_config_paths_field(key, "outdir_pq")
            os.makedirs(outdir_parquet, exist_ok=True)
            convert_variants([variant], str(gdac_index_path(input_path)), str(input_path),
                             str(outdir_parquet), args.download, args.convert)
    else:
        convert_variants(db, args.gdac_index or "./data/", args.db_nc,
                         args.db_parquet or "./data/parquet/", args.download, args.convert)

    elapsed_time = time.time() - start_time
    print("Total elapsed time: " + str(elapsed_time))

##########################################################################

if __name__ == "__main__":
    argogdac2parquet()
