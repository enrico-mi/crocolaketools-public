#!/usr/bin/env python3

## @file download_oleanderXBT.py
#
# CLI for downloading OleanderXBT data.
#
## @author David Nady <davidnady4yad@gmail.com>
#         Refactored by Mahi Sarwar Anol <anol.mahi@gmail.com>
#
## @date Wed 23 Jul 2025

##########################################################################
from crocolaketools.downloader.downloaderOleanderXBT import (
    OLEANDER_BASE_URL,
    DownloaderURLList,
)
from scripts import _cli

LOG_FILE = "oleanderXBT_download.log"

##########################################################################


def download_oleanderXBT(
    config=None,
    url_file=None,
    start_year=None,
    end_year=None,
    base_url=OLEANDER_BASE_URL,
    save_to=None,
    threads=4,
    dryrun=False,
    overwrite=False,
    log_file=LOG_FILE,
):
    """Resolve URLs and run the OleanderXBT downloader.

    Arguments
    ---------
    config     : configuration dict passed to DownloaderURLList.
                 If None, uses datasets.yaml defaults.
    url_file   : path to a text file containing one URL per line.
    start_year : first year to download (inclusive).
    end_year   : last year to download (inclusive).
    base_url   : ERDDAP base URL for OleanderXBT.
    save_to    : directory to save downloaded files. If None, uses datasets.yaml.
    threads    : number of parallel download threads.
    dryrun     : if True, print summary without downloading.
    overwrite  : if True, re-download files already present.
    log_file   : path to log file.
    """
    urls = DownloaderURLList.resolve_urls(
        url_file=url_file, start_year=start_year, end_year=end_year, base_url=base_url
    )
    if not urls:
        return

    downloader = DownloaderURLList(
        urls=urls,
        log_file=log_file,
        num_threads=threads,
        overwrite=overwrite,
        dryrun=dryrun,
        config=config,
        base_dir=save_to,
    )

    print(f"\nAttempting to download {len(urls)} files to: {downloader.base_dir}")
    completed, failed = downloader.download()

    print("\nOleanderXBT download finished.")
    if dryrun:
        print("Dry run complete. No files were actually downloaded.")
    else:
        print(f"Success: {completed}  Failed: {failed}")
        print(f"See '{log_file}' for details.")


def main():
    year = "year for downloading OleanderXBT data"
    args = _cli.parse_args(
        "Download OleanderXBT data from a list of URLs or by specifying years.",
        {
            "-u --url_file": "Path to a text file containing a list of URLs to download.",
            "--start_year": f"Start {year} (e.g., 2020).",
            "--end_year": f"End {year} (e.g., 2024).",
            "--base_url": "Base URL for constructing download links (default: ERDDAP OleanderXBT).",
            "--save_to": "Directory to save downloaded and unzipped files.",
            "--threads": "Number of threads to use for downloading.",
            "--dryrun": "If set, no files are downloaded.",
            "--overwrite": "If set, overwrite existing files.",
            "--log_file": f"Path to log file (default: {LOG_FILE}).",
        },
        {
            "--start_year": {"type": int},
            "--end_year": {"type": int},
            "--base_url": OLEANDER_BASE_URL,
            "--threads": {"type": int, "default": 4},
            "--dryrun": _cli.FLAG,
            "--overwrite": _cli.FLAG,
            "--log_file": LOG_FILE,
        },
    )

    # selects the OleanderXBT_PHY entry of datasets.yaml; OleanderXBT has PHY only
    config = {"db": "OleanderXBT", "db_type": "PHY"}
    # every other option is a download_oleanderXBT argument of the same name
    options = {k: v for k, v in vars(args).items() if not k.startswith("config")}
    download_oleanderXBT(config=config, **options)


##########################################################################

if __name__ == "__main__":
    _cli.run(main, __file__)
