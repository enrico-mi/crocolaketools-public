#!/usr/bin/env python3

## @file downloaderGLODAP.py
#
# Downloader for the GLODAPv2 Merged Master File (CSV).
#
## @author mahi-anol
#
## @date Fri 13 Mar 2026

##########################################################################
from crocolaketools.downloader.downloader import Downloader, first_reachable_url

##########################################################################

# GLODAPv3.2026 master file constants
GLODAP_VERSION = "3"
GLODAP_MASTER_FNAME = f"GLODAPv{GLODAP_VERSION}_Merged_Master_File.csv"

# Primary source: NOAA NCEI / OCADS (plain CSV)
GLODAP_URL_NCEI = (
    "https://www.ncei.noaa.gov/data/oceans/ncei/ocads/data/0315582/"
    + GLODAP_MASTER_FNAME
)

# GEOMAR mirror (fallback) -- serves the CSV as a zip archive
GLODAP_URL_GEOMAR = (
    f"https://glodap.info/glodap_files/v{GLODAP_VERSION}/"
    + GLODAP_MASTER_FNAME
    + ".zip"
)
##########################################################################


class DownloaderGLODAP(Downloader):
    """class DownloaderGLODAP: download the GLODAP Merged Master File
    (CSV) from NOAA NCEI (primary) or GEOMAR (fallback) and store it
    locally in its original, unmodified form, ready for ConverterGLODAP.

    The destination directory is resolved from the config dict /
    datasets.yaml. The GEOMAR mirror serves the CSV in a zip archive,
    which is extracted, so the local file is always a plain CSV.

    Typical usage
    -------------
    >>> config = {'db': 'GLODAP', 'db_type': 'PHY'}
    >>> d = DownloaderGLODAP(config=config)
    >>> d.glodap_download()
    """

    def __init__(
        self,
        config: dict = None,
        fname: str = GLODAP_MASTER_FNAME,
        overwrite: bool = False,
    ):
        """Constructor.

        Arguments
        ---------
        config    : configuration dictionary. Must contain at least
                    'db' (='GLODAP') and 'db_type' ('PHY' or 'BGC').
                    Any key not supplied is read from datasets.yaml.
        fname     : filename to save on disk.
        overwrite : if False (default) and the file already exists on
                    disk, the download is skipped.
        """
        super().__init__(config or {"db": "GLODAP", "db_type": "PHY"})
        self.fname = fname
        self.overwrite = overwrite

    def glodap_download(self):
        """Download the GLODAP master CSV to self.input_path from the first
        reachable source; return its path (also if already present).

        Raises RuntimeError if no source is reachable.
        """
        local_path = self.input_path / self.fname
        if self._is_already_downloaded(local_path):
            return local_path

        url = self.get_url()
        print(f"Downloading from {url} ...")
        if url == GLODAP_URL_GEOMAR:
            zip_path = local_path.with_name(local_path.name + ".zip")
            self._download_file(url, zip_path)
            self.unzip_file(zip_path)
        else:
            self._download_file(url, local_path)
        print(f"Saved to {local_path}")
        return local_path

    def get_url(self) -> str:
        """Return the first reachable download URL (NCEI, then GEOMAR);
        raise RuntimeError if neither is reachable."""
        return first_reachable_url([GLODAP_URL_NCEI, GLODAP_URL_GEOMAR], timeout=5)
