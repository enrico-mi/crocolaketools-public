#!/usr/bin/env python3

## @file argogdac2parquet.py
#
#
## @author Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Tue 03 Sep 2024

##########################################################################
import importlib.metadata
import os
import sys
import time
from pathlib import Path

from crocolaketools.config import config_paths as cfgp
from crocolaketools.converter.converterArgoGDAC import ConverterArgoGDAC
from crocolaketools.downloader.downloaderArgoGDAC import DownloaderArgoGDAC
from scripts import _cli

##########################################################################


def gdac_index_path(input_path):
    """Return the folder holding the GDAC index files for a mirror's dac/ folder.

    The mirror layout is <root>/ for the index files and <root>/GDAC/dac/ for
    the profiles, so the index folder is two levels above input_path.
    """
    return Path(os.path.abspath(input_path)).parent.parent


def convert_variants(
    db, gdac_path, outdir_nc, outdir_parquet, download_dbs, convert_dbs
):
    """Update and/or convert the Argo variants in db (["PHY"], ["BGC"] or both)."""
    if download_dbs.lower() == "true":
        dl_start_time = time.time()
        print("Updating the Argo databases...")
        print("Destination folder: " + outdir_nc)
        flist_phy, flist_bgc, metadata_phy, metadata_bgc = (
            DownloaderArgoGDAC().argo_download(gdac_path, outdir_nc, db, False)
        )
        print("Download elapsed time: " + str(time.time() - dl_start_time))

    else:
        print("Retrieving list of files from the Argo database(s)...")
        print("Looking into folder: " + outdir_nc)

        def listing(variant):  # (flist_phy, flist_bgc, metadata_phy, metadata_bgc)
            if variant not in db:
                return [], [], [], []
            downloader = DownloaderArgoGDAC()
            return downloader.argo_download(gdac_path, outdir_nc, [variant], True)

        flist_phy, _, metadata_phy, _ = listing("PHY")
        print("flist_phy: ")
        print(flist_phy)
        _, flist_bgc, _, metadata_bgc = listing("BGC")

    if convert_dbs.lower() == "true":
        conv_start_time = time.time()
        print("Converting the databases...")
        print("Destination folder: " + outdir_parquet)
        print("Files to convert (PHY): ")
        print(flist_phy)
        print("Files to convert (BGC): ")
        print(flist_bgc)

        flists, metadata = [flist_phy, flist_bgc], [metadata_phy, metadata_bgc]
        ConverterArgoGDAC.convert_dask_tools(
            flists, metadata, db, outdir_parquet, "./schemas/"
        )
        print("Conversion elapsed time: " + str(time.time() - conv_start_time))


def argogdac2parquet():

    start_time = time.time()

    # Flush output line by line, so the SLURM logs follow progress
    sys.stdout.reconfigure(line_buffering=True)
    sys.stderr.reconfigure(line_buffering=True)

    which = "(see --db option to specify only one of them)"
    args, use_config = _cli.parse_args(
        "Package to create parquet copy of Argo databases.",
        {
            "--version": "Show version and exit",
            "-d --download": f" If true (default), the Argo databases are updated {which}",
            "-c --convert": f" If true (default), the Argo databases are converted to parquet {which}",
            "--gdac_index": " Folder with the profiles index files (default: two levels above input_path in datasets.yaml; ./data/ with --db_nc)",
            "--db_nc": " Root folder where databases will be downloaded to (default: input_path in datasets.yaml). Given, the paths come from these options instead of datasets.yaml",
            "--db_parquet": " Folder where parquet database will be stored to (default: outdir_pq in datasets.yaml; ./data/parquet/ with --db_nc)",
            "--db": " If not specified, bot Argo Core and BGC profiles are downloaded and/or converted. If 'phy' or 'bgc', only the Core or BGC profiles are downloaded and/or converted.",
            "--checktime": " If true, it downloads and replaces files only if the file on the server is newer than the one on disk.",
        },
        {"--version": _cli.FLAG}
        | dict.fromkeys(["-d --download", "-c --convert", "--checktime"], "true"),
        # paths come from datasets.yaml unless --db_nc is given
        inputs=("--db_nc", ["--gdac_index", "--db_parquet"]),
    )

    if args.version:
        version = importlib.metadata.version(__package__)
        print(f"argo2parquet version: {version}")
        return

    db = ["PHY", "BGC"] if args.db is None else [args.db.upper()]

    if use_config:
        print("Using configuration from datasets.yaml")
        jobs = []
        for variant in db:
            key = "ARGO-GDAC_" + variant
            input_path = cfgp.get_config_paths_field(key, "input_path")
            outdir_parquet = cfgp.get_config_paths_field(key, "outdir_pq")
            os.makedirs(outdir_parquet, exist_ok=True)
            index = gdac_index_path(input_path)
            jobs.append(([variant], str(index), str(input_path), str(outdir_parquet)))
    else:
        parquet = args.db_parquet or "./data/parquet/"
        jobs = [(db, args.gdac_index or "./data/", args.db_nc, parquet)]
    for job in jobs:
        convert_variants(*job, args.download, args.convert)

    print("Total elapsed time: " + str(time.time() - start_time))


##########################################################################

if __name__ == "__main__":
    argogdac2parquet()
