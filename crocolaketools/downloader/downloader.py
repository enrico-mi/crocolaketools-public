#!/usr/bin/env python3

## @file downloader.py
#
# Base class for CrocoLakeTools downloaders.
#
## @author Enrico Milanese <enrico.milanese@whoi.edu>
#         Updated by David Nady <davidnady4yad@gmail.com>
#         Updated by Mahi Sarwar Anol <anol.mahi@gmail.com>
#
## @date Tue 11 Feb 2025

##########################################################################
import logging
import shutil
import time
import warnings
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import requests
from tqdm import tqdm

from crocolaketools import db_names
from crocolaketools.config import config_paths as cfgp

##########################################################################


def first_reachable_url(urls, timeout=10):
    """Return the first URL in urls that answers a HEAD request.

    Raises RuntimeError if none of them answer, so a caller never starts a
    download against a dead host.
    """
    for url in urls:
        try:
            response = requests.head(url, timeout=timeout, allow_redirects=True)
        except requests.RequestException as e:
            print(f"{url} is unreachable ({e}), trying the next one.")
            continue
        if response.ok:
            return url
        print(f"{url} returned status {response.status_code}, trying the next one.")
    raise RuntimeError(f"None of the URLs are reachable: {list(urls)}")


class Downloader:
    """class Downloader: common facilities to configure downloads for different
    databases, mirroring the Converter's path handling.
    """

    def __init__(self, config=None):
        """Constructor

        Arguments:

        config -- configuration dictionary. Must contain at least 'db' and
                  'db_type'. Keys it does not have are read from
                  datasets.yaml (and written into config).

        Relevant fields used by Downloader implementations:
        db            -- database name (e.g., 'OleanderXBT')
        db_type       -- 'PHY' or 'BGC'
        input_path    -- destination path where original files are stored
        overwrite     -- if True, re-download files already present (default: False)
        dryrun        -- if True, print summary without downloading (default: False)
        num_threads   -- number of parallel download threads (default: 4)
        """
        if config is None:
            raise ValueError("No config argument provided to Downloader.")

        db, db_type = config["db"], config["db_type"].upper()
        config_disk = cfgp.get_config_paths_db_dict(db + "_" + db_type)
        read_keys = [k for k in config_disk if k not in config]
        for k in ["db", "db_type"] if read_keys else []:
            if config[k] != config_disk[k]:
                warnings.warn(
                    f"User-specified and config file are not matching at key {k} (got {config[k]} and {config_disk[k]}), the user-specified value {config[k]} is used"
                )
        for k in read_keys:
            config[k] = config_disk[k]
        print("Downloader configuration:")
        print(config)

        if db not in db_names.databases:
            raise ValueError("Database db must be one of " + str(db_names.databases))
        if db_type not in ["PHY", "BGC"]:
            raise ValueError("Database db_type must be one of ['PHY', 'BGC']")
        self.db, self.db_type = db, db_type
        print(f"Setting up downloader for {db} database, using {db_type} parameters.")

        self.input_path = cfgp.resolve_config_path(config["input_path"])
        self.input_path.mkdir(parents=True, exist_ok=True)
        print("Original files will be stored at " + str(self.input_path))

        # subclasses may override these with their own constructor arguments
        self.overwrite = config.get("overwrite", False)
        self.dryrun = config.get("dryrun", False)
        self.num_threads = config.get("num_threads", 4)

    def _is_already_downloaded(self, local_path) -> bool:
        """Return True (and say so) if local_path exists and overwrite is False."""
        if self.overwrite or not Path(local_path).is_file():
            return False
        print(
            f"File already present at {local_path}. "
            "Use overwrite=True or use '--overwrite' flag to force re-download."
        )
        return True

    @staticmethod
    def _download_file(url, local_path, on_first_byte=None, timeout=120) -> None:
        """Stream url to local_path with a tqdm progress bar.

        Downloads to a temporary file first and renames it to local_path
        only after the download completes, so a failed or interrupted
        download never leaves a corrupt file behind. on_first_byte, if
        given, is called once the first data chunk arrives. Errors from
        requests are propagated.
        """
        local_path = Path(local_path)
        tmp_path = local_path.with_name(local_path.name + ".tmp")
        t0 = time.monotonic()
        try:
            with requests.get(url, stream=True, timeout=timeout) as response:
                response.raise_for_status()
                total_size = int(response.headers.get("content-length", 0))
                with (
                    open(tmp_path, "wb") as fh,
                    tqdm(
                        desc=local_path.name,
                        total=total_size,
                        unit="iB",
                        unit_scale=True,
                        unit_divisor=1024,
                    ) as bar,
                ):
                    for chunk in response.iter_content(chunk_size=8192):
                        if chunk and on_first_byte is not None:
                            on_first_byte()
                            on_first_byte = None
                        bar.update(fh.write(chunk))
                    size = bar.n
            tmp_path.replace(local_path)
        except Exception:
            tmp_path.unlink(missing_ok=True)
            raise
        logging.info(
            "%s: %.1f MiB in %.1fs.",
            local_path.name,
            size / 2**20,
            time.monotonic() - t0,
        )

    @staticmethod
    def unzip_file(zip_path) -> None:
        """Extract a zip archive to its parent directory and delete the zip,
        removing the __MACOSX folder macOS-created archives may include."""
        zip_path = Path(zip_path)
        with zipfile.ZipFile(zip_path, "r") as zip_ref:
            zip_ref.extractall(zip_path.parent)
        shutil.rmtree(zip_path.parent / "__MACOSX", ignore_errors=True)
        zip_path.unlink()

    def download_parallel(
        self, url_path_pairs: list, num_threads: int = 4, dryrun: bool = False
    ) -> tuple:
        """Download (url, local_path) pairs with num_threads threads and
        return the (completed, failed) counts.

        With dryrun, print what would be downloaded and its size (from a
        HEAD request) instead.
        """
        actual_threads = min(num_threads, len(url_path_pairs))
        logging.info(
            "Starting download of %d files with %d threads",
            len(url_path_pairs),
            actual_threads,
        )

        if dryrun:
            total_bytes, nb_new = 0, 0
            print("\nDry run summary:")
            for url, local_path in url_path_pairs:
                size_bytes = 0
                try:
                    head = requests.head(url, timeout=10, allow_redirects=True)
                    size_bytes = int(head.headers.get("content-length", 0))
                except requests.RequestException:
                    pass
                already = Path(local_path).is_file()
                if not already:
                    total_bytes += size_bytes
                    nb_new += 1
                status = "already exists, would skip" if already else "would download"
                print(
                    f"  {Path(local_path).name:<40} {self._format_size(size_bytes):>10}   ({status})"
                )
            print(
                f"\nTotal to download: {self._format_size(total_bytes)} "
                f"across {nb_new} file(s).\n"
            )
            return len(url_path_pairs), 0

        completed = failed = 0
        with ThreadPoolExecutor(max_workers=actual_threads) as executor:
            futures = {
                executor.submit(self._download_file, url, local_path): url
                for url, local_path in url_path_pairs
            }
            for future in as_completed(futures):
                try:
                    future.result()
                    completed += 1
                    logging.info("Downloaded %s", futures[future])
                except Exception as exc:
                    failed += 1
                    logging.error("Failed to download %s: %s", futures[future], exc)

        logging.info("Download completed. Success: %d, Failed: %d", completed, failed)
        return completed, failed

    @staticmethod
    def _format_size(size_bytes: int) -> str:
        """Return a human-readable string for a size in bytes (e.g. '1.29 MB')."""
        if size_bytes == 0:
            return "unknown"
        for unit in ["B", "KB", "MB", "GB"]:
            if size_bytes < 1024:
                return f"{size_bytes:.2f} {unit}"
            size_bytes /= 1024
        return f"{size_bytes:.2f} TB"
