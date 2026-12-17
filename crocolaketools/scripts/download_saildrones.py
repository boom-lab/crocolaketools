#!/usr/bin/env python3

## @file download_saildrones.py
#
#
## @author Alieldin Alaa <alieldinalaa04@gmail.com>
#
# @date Wed 18 Mar 2026

##########################################################################
import argparse
from datetime import datetime

from crocolaketools.config import config_paths as cfgp
from crocolaketools.downloader.downloaderSaildrones import DownloaderSaildrones
##########################################################################


def download_saildrones(
    config: dict = None,
    overwrite: bool = False,
) -> None:
    """Download Saildrones TPOS netCDF files using DownloaderSaildrones.

    Parameters
    ----------
    config    : configuration dict passed to DownloaderSaildrones.
                Must contain at least 'db' and 'db_type'.
                Defaults to {'db': 'Saildrones', 'db_type': 'PHY'}.
    overwrite : re-download even if file already exists.
    """
    downloader = DownloaderSaildrones(
        config=config,
        overwrite=overwrite,
    )
    downloader.saildrones_download()


#------------------------------------------------------------------------------#
def main():
    parser = argparse.ArgumentParser(
        description="Download Saildrones TPOS netCDF files from PMEL ERDDAP."
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        default=False,
        help="Re-download even if file already exists on disk",
    )


    cfgp.add_config_argument(parser)
    cfgp.add_config_dir_argument(parser)
    args = parser.parse_args()

    cfgp.apply_config_dir_argument(args)

    # selects the Saildrones_PHY entry of datasets.yaml; PHY and BGC come from the same files
    config = {'db': 'Saildrones', 'db_type': 'PHY'}

    download_saildrones(
        config=config,
        overwrite=args.overwrite,
    )

##########################################################################

if __name__ == "__main__":
    print(datetime.now())
    print()
    main()
    print("download_saildrones.py executed successfully")
    print()
    print(datetime.now())
    print(" ")
