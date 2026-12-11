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

from scripts import _cli

##########################################################################
# Dictionary of URLs
SHAREPOINT = "https://whoi-my.sharepoint.com/:u:/g/personal/enrico_milanese_whoi_edu/"
urls = {
    k: SHAREPOINT + v + "&download=1"
    for k, v in {
        "0007_PHY_CROCOLAKE-QC-MERGED": "IQDq9IvhvTxhRKkBRJXePgv7Aa4_HFGUxoIFiyE17wy3pzA?e=RaEVc7",
        "0007_BGC_CROCOLAKE-QC-MERGED": "IQC2iSTeq9BBS64act2e6XmFAVq97kMYNDEs1QQWZ5yYEHo?e=MngvtE",
        "1003_PHY_ARGO-QC": "IQBNu40Y2P5ZSZSLFzYpqmM2AWDmZlp7MwMLY0xpqjgKSO4?e=5BbdwY",
        "1003_BGC_ARGO-QC": "IQA4JlZ3A4pxTozhXtYik3dAAWPfC-u3MX4VBqD1rT5wo8U?e=6LqS3T",
        "1011_PHY_ARGO-CLOUD": "IQAqh2cAsU8gR7eP3yZ633asAZpPlASht_MjC1GdozhFo6k?e=XEHI3b",
        "1011_BGC_ARGO-CLOUD": "IQDCN7Ui7JcuS7991THex9r4AYI_CRF9G7HeYH0GgA79k5M?e=OVRxoU",
    }.items()
}


# ------------------------------------------------------------------------------#
def get_db_codename(db_name, db_type, qc):
    if db_name == "CROCOLAKE" and not qc:
        raise ValueError("CrocoLake database available only with QC.")
    if db_name not in ("CROCOLAKE", "ARGO"):
        return None
    if db_type not in ("PHY", "BGC"):
        raise ValueError("Invalid database type. Must be 'PHY' or 'BGC'.")
    if db_name == "CROCOLAKE":
        return f"0007_{db_type}_CROCOLAKE-QC-MERGED"
    return f"1003_{db_type}_ARGO-QC" if qc else f"1011_{db_type}_ARGO-CLOUD"


# ------------------------------------------------------------------------------#
def main():
    args = _cli.parse_args(
        "Script to download CrocoLake and Argo databases.",
        {
            "-d": "Name of database to download ('CrocoLake' or 'Argo')",
            "-t": "Type of variables ('PHY' or 'BGC')",
            "--qc": "(For Argo data only) Only best quality measurements are downloaded; use --no-qc to download all measurements independently of their QC values",
            "--destination": "Destination folder to download data to (default: ./CrocoLake)",
        },
        {
            "-d": {"required": True},
            "-t": {"required": True},
            "--qc": {"action": argparse.BooleanOptionalAction, "default": True},
            "--destination": "./CrocoLake",
        },
        config=False,
    )

    db_type = args.t.upper()
    db_name = args.d.upper()
    db_codename = get_db_codename(db_name, db_type, args.qc)
    extract_to = os.path.join(args.destination, db_codename, "")
    os.makedirs(extract_to, exist_ok=True)

    print(
        f"Downloading dataset {db_name}, type {db_type} (identifier: {db_codename})..."
    )
    _cli.download_and_unzip(urls[db_codename], extract_to + db_codename + ".zip")


##########################################################################
if __name__ == "__main__":
    main()
