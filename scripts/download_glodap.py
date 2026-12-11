#!/usr/bin/env python3

## @file download_glodap.py
#
# CLI for downloading the GLODAPv2 Merged Master File.
#
## @author mahi-anol
#
## @date Fri 13 Mar 2026

##########################################################################
from crocolaketools.downloader.downloaderGLODAP import (
    GLODAP_MASTER_FNAME,
    DownloaderGLODAP,
)
from scripts import _cli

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
    downloader = DownloaderGLODAP(config=config, fname=fname, overwrite=overwrite)
    return downloader.glodap_download()


# ------------------------------------------------------------------------------#


def main():
    args = _cli.parse_args(
        "Download the GLODAPv3 Merged Master File to a local directory.",
        {"--overwrite": "Re-download even if file already exists on disk"},
        {"--overwrite": _cli.FLAG},
    )
    # selects the GLODAP_PHY entry of datasets.yaml; one master file serves PHY and BGC
    config = {"db": "GLODAP", "db_type": "PHY"}
    download_glodap(config=config, overwrite=args.overwrite)


##########################################################################

if __name__ == "__main__":
    _cli.run(main, __file__)
