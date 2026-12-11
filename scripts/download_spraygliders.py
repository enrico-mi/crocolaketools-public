#!/usr/bin/env python3

## @file download_spraygliders.py
#
# CLI for downloading Spray Gliders Level-3 NetCDF files.
#
## @author mahi-anol
#
## @date Sat 21 Mar 2026

##########################################################################
import sys

from crocolaketools.downloader.downloaderSprayGliders import (
    SPRAY_BASE_URL,
    SPRAY_FILES,
    DownloaderSprayGliders,
)
from scripts import _cli

##########################################################################


def download_spraygliders(
    config: dict = None,
    fnames: dict = None,
    base_url: str = SPRAY_BASE_URL,
    overwrite: bool = False,
) -> tuple:
    """Download Spray Gliders Level-3 files; see DownloaderSprayGliders.
    Returns (up-to-date paths, {failed dataset ID: reason})."""
    downloader = DownloaderSprayGliders(
        config=config, fnames=fnames, base_url=base_url, overwrite=overwrite
    )
    paths = downloader.spray_download()
    return paths, downloader.failed


def select_files(names: list) -> tuple:
    """Return (SPRAY_FILES subset matching names by dataset ID or local
    filename, unmatched names)."""
    by_fname = {fname: dataset_id for dataset_id, fname in SPRAY_FILES.items()}
    ids = {name: name if name in SPRAY_FILES else by_fname.get(name) for name in names}
    selected = {i: SPRAY_FILES[i] for i in ids.values() if i is not None}
    return selected, [name for name, i in ids.items() if i is None]


# ------------------------------------------------------------------------------#


def main():
    args = _cli.parse_args(
        "Download Spray Gliders Level-3 NetCDF files to a local directory.",
        {
            "--overwrite": "Re-download even if files already exist on disk",
            "--files": "Subset to download, as local filenames or ERDDAP dataset IDs (e.g. --files CORC.nc binnedGS). Defaults to all files.",
        },
        {"--overwrite": _cli.FLAG, "--files": {"nargs": "+"}},
    )

    # selects the SprayGliders_PHY entry of datasets.yaml; PHY and BGC come from the same files
    config = {"db": "SprayGliders", "db_type": "PHY"}

    # if --files provided, build a subset dict from SPRAY_FILES
    fnames = None
    if args.files:
        fnames, unknown = select_files(args.files)
        if unknown:
            print(f"Warning: unknown filenames or dataset IDs ignored: {unknown}")

    _, failed = download_spraygliders(
        config=config, fnames=fnames, overwrite=args.overwrite
    )
    if failed:
        sys.exit(1)


##########################################################################

if __name__ == "__main__":
    _cli.run(main, __file__)
