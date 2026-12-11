#!/usr/bin/env python3

## @file download_saildrones.py
#
#
## @author Alieldin Alaa <alieldinalaa04@gmail.com>
#
# @date Wed 18 Mar 2026

##########################################################################
from crocolaketools.downloader.downloaderSaildrones import DownloaderSaildrones
from scripts import _cli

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
    DownloaderSaildrones(config=config, overwrite=overwrite).saildrones_download()


# ------------------------------------------------------------------------------#
def main():
    args = _cli.parse_args(
        "Download Saildrones TPOS netCDF files from PMEL ERDDAP.",
        {"--overwrite": "Re-download even if file already exists on disk"},
        {"--overwrite": _cli.FLAG},
    )
    # selects the Saildrones_PHY entry of datasets.yaml; PHY and BGC come from the same files
    config = {"db": "Saildrones", "db_type": "PHY"}
    download_saildrones(config=config, overwrite=args.overwrite)


##########################################################################

if __name__ == "__main__":
    _cli.run(main, __file__)
