#!/usr/bin/env python3

## @file download_demo_data.py
#
#
## @author Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Thu 29 May 2025

##########################################################################
from pathlib import Path

from scripts import _cli

URL = (
    "https://zenodo.org/records/16101615/files/crocolaketools_demo_data.zip?download=1"
)


# ------------------------------------------------------------------------------#
def main():
    args = _cli.parse_args(
        "Script to download demo datasets for CrocoLakeTools.",
        {
            "-d": "Destination folder to download data to (default: ./crocolake_demo_data/)"
        },
        config=False,
    )
    destination = Path(args.d) if args.d is not None else Path("./crocolake_demo_data")
    destination.mkdir(parents=True, exist_ok=True)

    print(f"Downloading test datasets...")
    _cli.download_and_unzip(URL, destination / "crocolaketools_demo_data.zip")


##########################################################################
if __name__ == "__main__":
    main()
