#!/usr/bin/env python3

## @file download_glodap.py
#
# CLI for downloading the GLODAPv2 Merged Master File.
#
## @author mahi-anol
#
## @date Fri 13 Mar 2026

##########################################################################
import argparse
from datetime import datetime

from crocolaketools.config import config_paths as cfgp
from crocolaketools.downloader.downloaderGLODAP import (
    GLODAP_MASTER_FNAME,
    DownloaderGLODAP,
)
##########################################################################


def download_glodap(
    config: dict = None,
    fname: str = GLODAP_MASTER_FNAME,
    overwrite: bool = False,
) -> str:
    """Download the GLODAP merged master CSV file.

    Parameters
    ----------
    config    : configuration dict passed to DownloaderGLODAP.
                Must contain at least 'db' and 'db_type'.
                Defaults to {'db': 'GLODAP', 'db_type': 'PHY'}.
    fname     : filename to save on disk.
    overwrite : re-download even if file already exists.

    Returns
    -------
    str
        Path to the downloaded file.
    """
    downloader = DownloaderGLODAP(
        config=config,
        fname=fname,
        overwrite=overwrite,
    )
    return downloader.glodap_download()


#------------------------------------------------------------------------------#

def main():
    parser = argparse.ArgumentParser(
        description="Download the GLODAPv3 Merged Master File to a local directory."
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

    # selects the GLODAP_PHY entry of datasets.yaml; one master file serves PHY and BGC
    config = {'db': 'GLODAP', 'db_type': 'PHY'}

    download_glodap(
        config=config,
        overwrite=args.overwrite,
    )


##########################################################################

if __name__ == "__main__":
    print(datetime.now())
    print()
    main()
    print("download_glodap.py executed successfully")
    print()
    print(datetime.now())
