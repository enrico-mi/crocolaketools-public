#!/usr/bin/env python3

## @file download_argo_gdac.py
#
#
## @author Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Tue 22 Apr 2025

##########################################################################
import ast
import os
from datetime import datetime
from pprint import pprint

import pandas as pd

from crocolaketools.downloader import argo_tools as at
from scripts import _cli

##########################################################################


def parse_range(coords_range):
    """Parse a lat or lon range given as "[x0,x1]"."""
    if coords_range is not None:
        try:
            coords_range = ast.literal_eval(coords_range)
        except ValueError as e:
            print(f"Invalid lat or lon format: {e}")
    return coords_range


def parse_time(time):
    """Parse an ISO 8601 datetime string into a timezone-naive timestamp."""
    if time is not None:
        try:
            time = pd.Timestamp(datetime.fromisoformat(time)).tz_localize(None)
        except ValueError as e:
            print(f"Invalid datetime format: {e}")
    return time


def main():
    iso = "format, already in UTC (e.g., '2023-10-01T15:30:00')"
    flag = _cli.FLAG
    args = _cli.parse_args(
        "Script to download Argo GDAC data to local mirror",
        {
            "--index": "Folder for the Argo Core and BGC index files (default: ./data/)",
            "--db": "bgc or phy",
            "--lat": "Latitude range as [lat0,lat1]",
            "--lon": "Longitude range as [lon0,lon1]",
            "--tstart": "Start date ISO 8601 " + iso,
            "--tend": "End date ISO 8601 " + iso,
            "--floats": "Float(s) WMO number (int or list of ints)",
            "--save_to": "Folder the profiles are downloaded to (default: <index>/GDAC/dac/)",
            "--dryrun": "If set, no files are downloaded",
            "--checktime": "If set, only download files if newer than those on disk",
            "--verbose": "If set, print additional information",
            "--dac_url": "URL of the GDAC server",
            "--overwrite": "If set, overwrite existing files",
            "--nproc": "Number of processes to use",
        },
        {
            "--index": "./data/",
            "--db": "phy",
            "--floats": {"type": int},
            "--dac_url": "https://usgodae.org/pub/outgoing/argo/dac/",
            "--nproc": {"type": int, "default": 1},
        }
        | dict.fromkeys(["--dryrun", "--checktime", "--verbose", "--overwrite"], flag),
        config=False,
    )

    # the mirror layout argogdac2parquet expects: index files two levels
    # above the dac/ folder that holds the profiles
    if args.save_to is None:
        args.save_to = os.path.join(args.index, "GDAC", "dac", "")

    # the options, with ranges and times parsed
    config = vars(args) | {
        "lat": parse_range(args.lat),
        "lon": parse_range(args.lon),
        "tstart": parse_time(args.tstart),
        "tend": parse_time(args.tend),
    }

    print("Calling argo_gdac with the following configuration:")
    pprint(config)

    wmos, _, wmos_fp = at.argo_gdac(
        gdac_path=config["index"],
        dataset=config["db"],
        lat_range=config["lat"],
        lon_range=config["lon"],
        start_date=config["tstart"],
        end_date=config["tend"],
        floats=config["floats"],
        save_to=config["save_to"],
        download_individual_profs=False,
        skip_downloads=False,
        dryrun=config["dryrun"],
        overwrite_profiles=config["overwrite"],
        NPROC=config["nproc"],
        verbose=config["verbose"],
        checktime=config["checktime"],
        dac_url_root=config["dac_url"],
    )

    print()
    print("Downloaded files:")
    pprint(wmos_fp)

    pprint("Total files to be downloaded: " + str(len(wmos_fp)))


##########################################################################

if __name__ == "__main__":
    _cli.run(main, __file__)
