#!/usr/bin/env python3

## @file downloaderSprayGliders.py
#
# Downloader for Spray Gliders Level-3 NetCDF files.
#
## @author mahi-anol
#
## @date Sat 21 Mar 2026

##########################################################################
import csv
import io
import os
import warnings
from pathlib import Path

import requests

from crocolaketools.downloader.downloader import Downloader

##########################################################################

# ERDDAP files/ service; dataset listings are at <id>/.csv
SPRAY_BASE_URL = "https://spraydata.ucsd.edu/erddap/files"

# all binned datasets on the server
SPRAY_DATASETS_URL = (
    "https://spraydata.ucsd.edu/erddap/tabledap/allDatasets.csv"
    "?datasetID,title&datasetID=~%22binned.*%22"
)

# ERDDAP dataset ID -> local filename (fixed; ConverterSprayGliders uses it).
# The remote filename is read from the listing.
SPRAY_FILES = dict(
    s.split(":")
    for s in (
        "binnedCalypso:Calypso.nc binnedCORC:CORC.nc binnedCUGNalong:CUGN_along.nc "
        "binnedCUGN56:CUGN_line_56.nc binnedCUGN66:CUGN_line_66.nc "
        "binnedCUGN80:CUGN_line_80.nc binnedCUGN90:CUGN_line_90.nc "
        "binnedCUGN93:CUGN_line_93.nc binnedFLEAT:FLEAT.nc binnedGoM:GoM.nc "
        "binnedGS:GulfStream.nc binnedHawaii:Hawaii.nc binnedMabSwot:mab_swot.nc "
        "binnedNASCar:NASCar.nc binnedNLIWI_IWISE:NLIWI_IWISE.nc binnedOKMC:OKMC.nc "
        "binnedPEACH:PEACH.nc binnedRoger:ROGER.nc binnedSolomon:Solomon.nc"
    ).split()
)

_HEADERS = {"User-Agent": "Mozilla/5.0"}
##########################################################################


class DownloaderSprayGliders(Downloader):
    """class DownloaderSprayGliders: download Spray Gliders Level-3 NetCDF
    files, unmodified, for ConverterSprayGliders.

    Each dataset's single .nc file is saved under its local name in
    self.fnames. Files with the server's size and mtime are skipped.
    Failures are collected in self.failed (dataset ID -> reason).
    """

    def __init__(
        self,
        config: dict = None,
        fnames: dict = None,
        base_url: str = SPRAY_BASE_URL,
        overwrite: bool = False,
        datasets_url: str = SPRAY_DATASETS_URL,
    ):
        """Constructor.

        Arguments
        ---------
        config      : must contain 'db' and 'db_type'; other keys from
                      datasets.yaml. 'input_path' is the destination.
        fnames      : {dataset ID: local filename}; default SPRAY_FILES
        base_url    : ERDDAP files/ URL
        overwrite   : re-download unchanged files
        datasets_url: allDatasets query for binned datasets
        """
        super().__init__(config or {"db": "SprayGliders", "db_type": "PHY"})
        self.fnames = SPRAY_FILES if fnames is None else fnames
        self.base_url = base_url
        self.overwrite = overwrite
        self.datasets_url = datasets_url
        self.failed = {}

    def spray_download(self) -> list:
        """Download the files in self.fnames; return the up-to-date paths.
        Failures go to self.failed and do not stop the other datasets."""
        self.failed = {}
        self.check_new_datasets()
        up_to_date = []
        for dataset_id, fname in self.fnames.items():
            try:
                local_path = Path(self.input_path) / fname
                up_to_date.append(self._update(dataset_id, local_path))
            except Exception as e:
                print(f"Error: {dataset_id}: {e}")
                self.failed[dataset_id] = str(e)
        if self.failed:
            print(f"\n{len(self.failed)} Spray dataset(s) failed:")
            print("\n".join(f"  {d}: {reason}" for d, reason in self.failed.items()))
        return up_to_date

    def _update(self, dataset_id: str, local_path: Path) -> Path:
        """Bring local_path up to date with the .nc file of dataset_id."""
        try:
            entry = self._remote_nc_entry(dataset_id)
        except Exception as e:
            raise RuntimeError(f"listing failed: {e}") from e
        if not self._needs_download(local_path, entry):
            print(f"{local_path.name} is unchanged on the server, skipping.")
            return local_path
        url = f"{self.base_url}/{dataset_id}/{entry['name']}"
        print(f"Downloading {local_path.name} from {url} ...")
        try:
            self._download_file(url, local_path)
        except Exception as e:
            raise RuntimeError(f"download of {url} failed: {e}") from e
        # mtime not set on a size mismatch: the next run re-downloads it
        if (size := local_path.stat().st_size) != entry["size"]:
            raise RuntimeError(f"downloaded {size} bytes, listing says {entry['size']}")
        os.utime(local_path, ns=(entry["mtime_ms"] * 1_000_000,) * 2)
        print(f"Saved to {local_path}")
        return local_path

    def get_url(self, dataset_id: str) -> str:
        """Return the URL of the single .nc file of dataset_id."""
        name = self._remote_nc_entry(dataset_id)["name"]
        return f"{self.base_url}/{dataset_id}/{name}"

    @staticmethod
    def _get_csv(url: str) -> csv.DictReader:
        response = requests.get(url, timeout=30, headers=_HEADERS)
        response.raise_for_status()
        return csv.DictReader(io.StringIO(response.text))

    def list_remote_files(self, dataset_id: str) -> list:
        """Return the listing of dataset_id as dicts with 'name',
        'mtime_ms' (epoch ms) and 'size' (bytes); both None for directories."""
        url = f"{self.base_url}/{dataset_id}/.csv"
        reader = self._get_csv(url)
        if not {"Name", "Last modified", "Size"} <= set(reader.fieldnames or []):
            raise RuntimeError(f"bad listing header {reader.fieldnames} at {url}")
        entries = []
        for row in (r for r in reader if r["Name"]):
            file = not row["Name"].endswith("/")  # directories have neither
            mtime = int(row["Last modified"]) if file else None
            size = int(row["Size"]) if file else None
            entries.append({"name": row["Name"], "mtime_ms": mtime, "size": size})
        return entries

    def list_binned_datasets(self) -> list:
        """Return the IDs of all binned datasets on the server."""
        # skip ERDDAP's empty first row
        rows = self._get_csv(self.datasets_url)
        return [r["datasetID"] for r in rows if r["datasetID"]]

    def check_new_datasets(self) -> list:
        """Warn about, and return, server datasets not in SPRAY_FILES."""
        try:
            remote_ids = self.list_binned_datasets()
        except Exception as e:
            warnings.warn(f"Could not read the Spray dataset list: {e}")
            return []
        new_ids = [d for d in remote_ids if d not in SPRAY_FILES]
        if new_ids:
            warnings.warn(
                f"Spray datasets not in SPRAY_FILES, not downloaded: {new_ids}"
            )
        return new_ids

    def _remote_nc_entry(self, dataset_id: str) -> dict:
        """Return the listing entry of the single .nc file; raise
        RuntimeError on zero or several."""
        entries = self.list_remote_files(dataset_id)
        names = [e for e in entries if e["name"].endswith(".nc")]
        if len(names) != 1:
            raise RuntimeError(
                f"expected one .nc file in {dataset_id}, found {len(names)}: "
                f"{[e['name'] for e in names]}"
            )
        return names[0]

    def _needs_download(self, local_path: Path, entry: dict) -> bool:
        """Return True if local_path must be (re-)downloaded."""
        if self.overwrite or not local_path.is_file():
            return True
        st = local_path.stat()
        mtime_ms = st.st_mtime_ns // 1_000_000
        return st.st_size != entry["size"] or mtime_ms < entry["mtime_ms"]
