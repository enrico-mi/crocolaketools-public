#!/usr/bin/env python3

## @file downloaderOleanderXBT.py
#
# Downloader for OleanderXBT netCDF files.
#
## @author David Nady <davidnady4yad@gmail.com>
#         Adapted from Enrico Milanese <enrico.milanese@whoi.edu>
#         Refactored by Mahi Sarwar Anol <anol.mahi@gmail.com>
#
## @date Wed 23 Jul 2025

##########################################################################
import html
import logging
import re
from pathlib import Path
from urllib.parse import urlparse

import requests

from crocolaketools.downloader.downloader import Downloader
from crocolaketools.utils.logger_configurator import configure_logging

##########################################################################

# Base ERDDAP URL for OleanderXBT files
OLEANDER_BASE_URL = (
    "http://erddap.oleander.bios.edu:8080/erddap/files/oleanderXbtNcFiles"
)
##########################################################################


class DownloaderURLList(Downloader):
    """class DownloaderURLList: build and download a list of OleanderXBT URLs.

    Resolves which years are available on the ERDDAP server, builds the
    zip URL of each year, downloads the zips in parallel and extracts them.

    Typical usage
    -------------
    >>> downloader = DownloaderURLList(urls=urls, num_threads=4)
    >>> downloader.download()
    """

    def __init__(
        self,
        urls: list,
        log_file: str = "oleanderXBT_download.log",
        num_threads: int = 4,
        overwrite: bool = False,
        dryrun: bool = False,
        config: dict = None,
        base_dir=None,
    ):
        """Constructor.

        Arguments
        ---------
        urls        : list of zip file URLs to download.
        log_file    : path to log file.
        num_threads : number of concurrent download threads.
        overwrite   : if True, re-download files even if already present.
        dryrun      : if True, log what would be downloaded without fetching.
        config      : optional config dict with at least {'db', 'db_type'}.
                      Defaults to OleanderXBT PHY from datasets.yaml.
        base_dir    : optional destination directory. If None, uses the
                      input_path resolved by the base Downloader.
        """
        super().__init__(config or {"db": "OleanderXBT", "db_type": "PHY"})
        self.urls = urls
        base_dir = (
            base_dir if base_dir is not None else getattr(self, "input_path", None)
        )
        self.base_dir = None if base_dir is None else Path(base_dir)
        self.log_file = log_file
        self.num_threads = num_threads
        self.overwrite = overwrite
        self.dryrun = dryrun
        configure_logging(self.log_file)

    def download(self) -> tuple:
        """Download all URLs to base_dir, unzip each archive, and return
        (completed, failed). Years whose NetCDF files already exist are
        skipped unless overwrite=True."""
        url_path_pairs = []
        for url in self.urls:
            zip_path = self.base_dir / Path(urlparse(url).path).name
            if not self.overwrite and self._nc_files_exist(zip_path):
                logging.info(
                    "NetCDF files for %s already exist, skipping.", zip_path.name
                )
            else:
                url_path_pairs.append((url, zip_path))
        if not url_path_pairs:
            logging.info("Nothing to download.")
            return 0, 0

        completed, failed = self.download_parallel(
            url_path_pairs, num_threads=self.num_threads, dryrun=self.dryrun
        )
        for _url, zip_path in [] if self.dryrun else url_path_pairs:
            if zip_path.is_file():
                try:
                    self.unzip_file(zip_path)
                    logging.info("Extracted %s", zip_path)
                    print(f"Extracted {zip_path.name}")
                except Exception as exc:
                    logging.error("Failed to extract %s: %s", zip_path, exc)
        return completed, failed

    def _nc_files_exist(self, zip_path) -> bool:
        """Return True if the directory of zip_path has .nc files whose names
        start with the year the zip filename starts with."""
        zip_path = Path(zip_path)
        year = zip_path.name[:4]
        return zip_path.parent.is_dir() and any(
            f.suffix == ".nc" and f.name.startswith(year)
            for f in zip_path.parent.iterdir()
        )

    # ------------------------------------------------------------------ #
    # OleanderXBT-specific URL building                                  #
    # ------------------------------------------------------------------ #

    @staticmethod
    def get_available_years(base_url: str = OLEANDER_BASE_URL) -> list:
        """Return the sorted years that have a zip file in the ERDDAP
        directory listing at base_url."""
        try:
            response = requests.get(base_url, timeout=30)
            response.raise_for_status()
        except requests.RequestException as exc:
            logging.error("Error fetching directory listing: %s", exc)
            return []
        years = re.findall(r"(\d{4})_xbt_nc\.zip", html.unescape(response.text))
        return sorted(set(int(y) for y in years))

    @staticmethod
    def build_urls(years: list, base_url: str = OLEANDER_BASE_URL) -> list:
        """Return the zip URL of each year in years."""
        return [f"{base_url}/{year}_xbt_nc.zip" for year in years]

    @staticmethod
    def resolve_urls(
        url_file: str = None,
        start_year: int = None,
        end_year: int = None,
        base_url: str = OLEANDER_BASE_URL,
    ) -> list:
        """Resolve the list of URLs to download based on user arguments:
        - url_file provided: read URLs from file, one per line
        - start_year and end_year provided: URLs for that (inclusive) range
        - neither provided: prompt user and download all available years
        Returns an empty list if cancelled.
        """
        available_years = DownloaderURLList.get_available_years(base_url)
        if not available_years:
            print("Could not fetch available years from the server. Exiting.")
            return []
        min_year, max_year = min(available_years), max(available_years)

        if url_file:
            with open(url_file, "r") as f:
                return [url.strip() for url in f if url.strip()]
        if start_year and end_year:
            if start_year < min_year:
                print(
                    f"Warning: start year {start_year} is before {min_year}. Adjusting."
                )
            years = range(max(start_year, min_year), end_year + 1)
            return DownloaderURLList.build_urls(years, base_url)

        print(
            f"\nWarning: No --url_file or --start_year/--end_year provided. "
            f"Defaulting to all available years ({min_year}-{max_year})."
        )
        if input("Do you want to continue? (y/N): ").strip().lower() != "y":
            print("Download cancelled.")
            return []
        return DownloaderURLList.build_urls(available_years, base_url)
