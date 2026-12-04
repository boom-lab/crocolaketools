#!/usr/bin/env python3

## @file download_crocolake.py
#
#
## @author Enrico Milanese <enrico.milanese@whoi.edu>
#
## Moved from crocolakeloader (scripts/download_db.py) and renamed during the
## incorporation of crocolakeloader into crocolaketools (Issue #72).
#
## @date Thu 27 Feb 2025

##########################################################################
import argparse
import os
import requests
from tqdm import tqdm
import zipfile
##########################################################################
# Dictionary of URLs
urls = {}
urls["0007_PHY_CROCOLAKE-QC-MERGED"] = "https://whoi-my.sharepoint.com/:u:/g/personal/enrico_milanese_whoi_edu/IQDq9IvhvTxhRKkBRJXePgv7Aa4_HFGUxoIFiyE17wy3pzA?e=RaEVc7&download=1"
urls["0007_BGC_CROCOLAKE-QC-MERGED"] = "https://whoi-my.sharepoint.com/:u:/g/personal/enrico_milanese_whoi_edu/IQC2iSTeq9BBS64act2e6XmFAVq97kMYNDEs1QQWZ5yYEHo?e=MngvtE&download=1"
urls["1003_PHY_ARGO-QC"] = "https://whoi-my.sharepoint.com/:u:/g/personal/enrico_milanese_whoi_edu/IQBNu40Y2P5ZSZSLFzYpqmM2AWDmZlp7MwMLY0xpqjgKSO4?e=5BbdwY&download=1"
urls["1003_BGC_ARGO-QC"] = "https://whoi-my.sharepoint.com/:u:/g/personal/enrico_milanese_whoi_edu/IQA4JlZ3A4pxTozhXtYik3dAAWPfC-u3MX4VBqD1rT5wo8U?e=6LqS3T&download=1"
urls["1011_PHY_ARGO-CLOUD"] = "https://whoi-my.sharepoint.com/:u:/g/personal/enrico_milanese_whoi_edu/IQAqh2cAsU8gR7eP3yZ633asAZpPlASht_MjC1GdozhFo6k?e=XEHI3b&download=1"
urls["1011_BGC_ARGO-CLOUD"] = "https://whoi-my.sharepoint.com/:u:/g/personal/enrico_milanese_whoi_edu/IQDCN7Ui7JcuS7991THex9r4AYI_CRF9G7HeYH0GgA79k5M?e=OVRxoU&download=1"

#------------------------------------------------------------------------------#
def get_db_codename(db_name, db_type, qc):

    if db_name=="CROCOLAKE":
        if not qc:
            raise ValueError("CrocoLake database available only with QC.")
        if db_type=="PHY":
            return "0007_PHY_CROCOLAKE-QC-MERGED"
        elif db_type=="BGC":
            return "0007_BGC_CROCOLAKE-QC-MERGED"
        else:
            raise ValueError("Invalid database type. Must be 'PHY' or 'BGC'.")

    elif db_name=="ARGO":
        if db_type=="PHY":
            if qc:
                return "1003_PHY_ARGO-QC"
            else:
                return "1011_PHY_ARGO-CLOUD"
        elif db_type=="BGC":
            if qc:
                return "1003_BGC_ARGO-QC"
            else:
                return "1011_BGC_ARGO-CLOUD"
        else:
            raise ValueError("Invalid database type. Must be 'PHY' or 'BGC'.")

#------------------------------------------------------------------------------#
def download_file(url, local_filename):
    """Download a file from a URL and save it locally.

    Args:
    url (str)             --  URL of the file to download.
    local_filename (str)  --  Local filename to save the file to.
    """
    try:
        with requests.get(url, stream=True) as r:
            r.raise_for_status()
            total_size = int(r.headers.get('content-length', 0))
            with open(local_filename, "wb") as f, tqdm(
                desc=local_filename,
                total=total_size,
                unit='iB',
                unit_scale=True,
                unit_divisor=1024,
            ) as bar:
                for chunk in r.iter_content(chunk_size=8192):
                    size = f.write(chunk)
                    bar.update(size)
            # with open(local_filename, "wb") as f:
            #     for chunk in r.iter_content(chunk_size=8192):
            #         f.write(chunk)
    except requests.exceptions.RequestException as e:
        print(f"An error occurred: {e}")

#------------------------------------------------------------------------------#
def unzip_file(zip_filepath, extract_to):
    """Unzip a file to a specified directory.

    Args:
    zip_filepath (str)  --  Path to the zip file to extract.
    extract_to (str)    --  Directory to extract the zip file to.
    """

    with zipfile.ZipFile(zip_filepath, "r") as zip_ref:
        zip_ref.extractall(extract_to)

#------------------------------------------------------------------------------#
def main():
    parser = argparse.ArgumentParser(description='Script to download CrocoLake and Argo databases.')
    parser.add_argument('-d', type=str, help="Name of database to download ('CrocoLake' or 'Argo')", required=True)
    parser.add_argument('-t', type=str, help="Type of variables ('PHY' or 'BGC')", required=True)
    parser.add_argument('--qc', help="(For Argo data only) Only best quality measurements are downloaded; use --no-qc to download all measurements independently of their QC values", action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument('--destination', type=str, help="Destination folder to download data to (default: ./CrocoLake)", required=False, default="./CrocoLake")

    args = parser.parse_args()

    destination = args.destination

    db_type = args.t.upper()
    db_name = args.d.upper()

    db_codename = get_db_codename(db_name, db_type, args.qc)
    if not destination[-1] == "/":
        destination += "/"
    extract_to = destination + db_codename + "/"
    os.makedirs(extract_to, exist_ok=True)

    local_zipfile = extract_to + db_codename + ".zip"

    # Download the dataset
    print(f"Downloading dataset {db_name}, type {db_type} (identifier: {db_codename})...")
    download_file(urls[db_codename], local_zipfile)

    # Unzip the dataset
    print("Unzipping dataset...")
    unzip_file(local_zipfile, extract_to)

    # Clean up
    print("Cleaning up...")
    os.remove(local_zipfile)

    print("Database setup complete.")

##########################################################################
if __name__ == "__main__":
    main()
