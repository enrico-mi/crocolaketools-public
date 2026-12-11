#!/usr/bin/env python3

## @file downloaderSaildrones.py
#
#
## @author Alieldin Alaa <alieldinalaa04@gmail.com>
#
## @date Wed 18 Mar 2026

##########################################################################
import time
from pathlib import Path
from urllib.parse import urlparse

from crocolaketools.downloader.downloader import Downloader

##########################################################################

# PMEL server base URL
SAILDRONES_SERVER = "https://www.pmel.noaa.gov/ocs/"
DEFAULT_PREFIX = "sites/default/files/"
LWR_PREFIX = "pubs-ocs/saildrone_lwr/"
DEFAULT_SUFFIX = "_1min.nc_.zip"
LWR_SUFFIX = "_1min.nc.zip"

# Saildrones TPOS dataset IDs (the _LWR ones are stored elsewhere)
SAILDRONES_DATASET_IDS = [
    (
        LWR_PREFIX + "TPOS-" + m + LWR_SUFFIX
        if m.endswith("_LWR")
        else DEFAULT_PREFIX + "TPOS-" + m + DEFAULT_SUFFIX
    )
    for m in (
        "2017_SD1005 2017_SD1006 2018_SD1005 2018_SD1006 2018_SD1029 2018_SD1030 "
        "2019_SD1066 2019_SD1067 2019_SD1068 2019_SD1069 2021_SD1065 2021_SD1066 "
        "2022_SD1033 2022_SD1052 2022_SD1033_LWR 2022_SD1052_LWR 2023_SD1030 "
        "2023_SD1033 2023_SD1079 2023_SD1030_LWR 2023_SD1079_LWR 2024_SD1033 "
        "2024_SD1090"
    ).split()
]

# Download URLs for each dataset in zip format
SAILDRONES_URLS = [f"{SAILDRONES_SERVER}{did}" for did in SAILDRONES_DATASET_IDS]
##########################################################################


class DownloaderSaildrones(Downloader):
    """class DownloaderSaildrones: methods to download Saildrones
    TPOS netCDF files (missions 1-7) directly from the PMEL website archives.
    """

    def __init__(self, config: dict = None, overwrite: bool = False):
        """Initialize the Saildrones downloader.

        Arguments:
        config    -- configuration dictionary (must contain 'db' and 'db_type').
        overwrite -- if True, re-download files that already exist.
        """
        super().__init__(config or {"db": "Saildrones", "db_type": "PHY"})
        self.overwrite = overwrite

    def saildrones_download(self) -> None:
        """Loop through the known Saildrones URLs, skip files that
        are already on disk, download the zips, and extract them.
        """
        start_time = time.time()
        print("Downloading Saildrones from PMEL website...")

        for url in self.get_url():
            zip_fname = Path(urlparse(url).path).name
            nc_fname = zip_fname.replace(".nc_.zip", ".nc").replace(".nc.zip", ".nc")
            local_nc_path = self.input_path / nc_fname.removesuffix(".zip")
            local_zip_path = self.input_path / zip_fname
            if self._is_already_downloaded(local_nc_path):
                continue

            print(f"Downloading from {url} ...")
            try:
                self._download_file(url, local_zip_path)
                print(f"Saved archive to {local_zip_path}, extracting...")
                self.unzip_file(local_zip_path)
                print(f"Extracted to {local_nc_path}")
            except Exception as e:
                print(f"Error downloading/extracting {zip_fname}: {e}")
                local_zip_path.unlink(missing_ok=True)

        print("done.")
        print("Time to download Saildrones database: " + str(time.time() - start_time))

    def get_url(self) -> list:
        """Returns the list of URLs."""
        return SAILDRONES_URLS
