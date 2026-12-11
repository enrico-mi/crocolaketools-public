#!/usr/bin/env python3

## @file downloaderERDDAP.py
#
# Contains base class for Interacting with ERDDAP servers
# (uses erddapy package internally and inherited from base downloader class).
#
## @author Mahi Sarwar Anol <anol.mahi@gmail.com>
#
## @date Sunday 26 June, 2026

################################################################################################
import logging
import re
import shutil
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, List, Optional, Tuple

import pandas as pd
import requests
from erddapy import ERDDAP
from erddapy.core.url import urlopen
from requests.exceptions import ChunkedEncodingError, HTTPError, ReadTimeout
from requests.exceptions import ConnectionError as RequestsConnectionError

from crocolaketools.downloader.downloader import Downloader

ERDDAP_TS_FMT = "%Y-%m-%dT%H:%M:%SZ"
TMP_CHUNKS_DIR = "tmp_chunks"

# Retry settings for transient server errors on (503, 429, 500)
RETRY_STATUS_CODES = {429, 500, 503}
RETRY_BACKOFF = [15, 30, 60]  # seconds to wait before each retry
MAX_RETRIES = len(RETRY_BACKOFF)
# tried in descending order; if a chunk returns 413, the next size down is used
CHUNK_SCHEDULE_HOURS = [24, 12, 6]

HTTP_TIMEOUT = (30, 600)  # (connect_timeout, read_timeout) seconds


def _http_status(exc) -> Optional[int]:
    """Return the status code of an HTTPError, None for anything else."""
    if isinstance(exc, HTTPError) and exc.response is not None:
        return exc.response.status_code
    return None


class FirstByteGate:
    """
    Limits how many chunk requests can be in ERDDAP's build phase at once.

    ERDDAP loads all source files into memory before sending the first byte,
    so overlapping requests hit memory limits fast and cause 503s.
    Once a chunk starts streaming, the next one can begin its build phase.
    """

    def __init__(self):
        # starts at 0 so the first wait() blocks until explicitly released
        self._sem = threading.Semaphore(0)

    def wait(self):
        """Block until the current chunk signals it has started streaming."""
        self._sem.acquire()

    def make_callback(self) -> Callable:
        """Return a callable that releases the gate exactly once."""
        released = threading.Event()

        def _once():
            if not released.is_set():
                released.set()
                self._sem.release()

        return _once


class NoOpGate:
    """
    Drop-in replacement for FirstByteGate that never blocks.

    Used when gated_parallel_download=False: all chunk requests fire
    immediately, with concurrency bounded only by num_threads.
    """

    def wait(self):
        pass

    def make_callback(self) -> Callable:
        return lambda: None


class DownloaderERDDAP(Downloader):
    """Base class for downloaders that sync the datasets of an ERDDAP server
    to one parquet file each. Subclasses set SERVER_URL and may override
    _filter_datasets() and _request_variables()."""

    SERVER_URL: str = ""
    PROTOCOL: str = "tabledap"
    RESPONSE_FORMAT: str = "parquet"

    def __init__(self, config: dict = None):
        if config is None:
            raise ValueError("No config argument provided to DownloaderERDDAP.")
        super().__init__(config)

        self.server_url = config.get("server_url", self.SERVER_URL)
        self.protocol = config.get("protocol", self.PROTOCOL)
        self.response_format = config.get("response_format", self.RESPONSE_FORMAT)
        # if False, chunk requests fire without the first-byte gate (see NoOpGate)
        self.gated_parallel_download = config.get("gated_parallel_download", True)
        # sync=True: compare server timestamps, re-download updated files
        # sync=False: download missing files only, no timestamp check
        self.sync = config.get("sync", False)

        # Optional user-defined constraints from datasets.yaml.
        # Supports all 7 ERDDAP tabledap operators: =, !=, =~, <, <=, >, >=
        # time>= / time<= clamp the chunking window in _download_one.
        # All other constraints are passed to ERDDAP on every chunk request.
        constraints = dict(config.get("constraints", {}))
        self.time_start = self._parse_time(constraints.pop("time>=", None))
        self.time_end = self._parse_time(constraints.pop("time<=", None))
        self.extra_constraints = constraints

        # dataset_id -> coverage bounds from the allDatasets catalogue,
        # filled by list_dataset_ids() and used to skip datasets whose
        # coverage cannot match the constraints
        self._dataset_bounds = {}
        self._erddap = ERDDAP(server=self.server_url, protocol=self.protocol)

    # ------------------------------------------------------------------ #
    # Catalogue and dataset metadata                                     #
    # ------------------------------------------------------------------ #

    def list_dataset_ids(self) -> list:
        """
        Return all dataset IDs from the ERDDAP catalogue.

        The catalogue also reports each dataset's time/lat/lon/altitude
        coverage, so the bounds are cached here (no extra requests) for
        the constraint checks in _build_download_queue and _download_one.
        """
        self._erddap._dataset_id = "allDatasets"
        self._erddap.constraints = {}
        self._erddap.variables = ["datasetID"] + [
            m + v
            for v in ("Time", "Latitude", "Longitude", "Altitude")
            for m in ("min", "max")
        ]
        df = self._erddap.to_pandas()
        # csvp responses append units to the column names, e.g. "minTime (UTC)"
        df.columns = [c.split(" (")[0] for c in df.columns]
        self._dataset_bounds = self._parse_bounds(df)
        dataset_ids = [d for d in df["datasetID"] if d != "allDatasets"]
        return self._filter_datasets(dataset_ids)

    @staticmethod
    def _parse_time(ts: Optional[str]) -> Optional[datetime]:
        """Parse an ERDDAP timestamp string into an aware UTC datetime."""
        if ts is None:
            return None
        return datetime.strptime(ts, ERDDAP_TS_FMT).replace(tzinfo=timezone.utc)

    @staticmethod
    def _parse_bounds(df: pd.DataFrame) -> dict:
        """
        Map dataset IDs to the coverage bounds reported by allDatasets.

        Depth is derived from altitude (positive up, so depth = -altitude);
        the server does not order min/maxAltitude consistently, so the
        pair is sorted here. Missing values become None (= unknown).
        """

        def _num(value):
            try:
                value = float(value)
            except (TypeError, ValueError):
                return None
            return None if pd.isna(value) else value

        def _time(value):
            value = pd.to_datetime(value, utc=True, errors="coerce")
            return None if pd.isna(value) else value.to_pydatetime()

        bounds = {}
        for row in df.to_dict("records"):
            b = {f"t_{m}": _time(row.get(m + "Time")) for m in ("min", "max")}
            for key, name in (("lat", "Latitude"), ("lon", "Longitude")):
                b.update(
                    {f"{key}_{m}": _num(row.get(m + name)) for m in ("min", "max")}
                )
            alt = [_num(row.get("minAltitude")), _num(row.get("maxAltitude"))]
            depths = sorted(-a for a in alt) if None not in alt else [None, None]
            b["depth_min"], b["depth_max"] = depths
            bounds[row["datasetID"]] = b
        return bounds

    def _intersects_constraints(self, dataset_id: str) -> bool:
        """
        Check the dataset's catalogue bounds against the user constraints.

        Only time, latitude, longitude and depth can be checked here (the
        only bounds allDatasets reports); everything else is enforced by
        ERDDAP on the actual data requests. A dataset is ruled out only
        when its known coverage provably misses the requested range, so
        unknown bounds always pass. Strict operators (>, <) are treated
        like >=/<=, which at worst lets a boundary-touching dataset
        through to the download stage.
        """
        b = self._dataset_bounds.get(dataset_id)
        if not b:
            return True
        c = self.extra_constraints
        wanted = {"t": (self.time_start, self.time_end)}
        for key, var in (("lat", "latitude"), ("lon", "longitude"), ("depth", "depth")):
            wanted[key] = (
                c.get(var + ">=", c.get(var + ">")),
                c.get(var + "<=", c.get(var + "<")),
            )
        for key, (want_lo, want_hi) in wanted.items():
            lo, hi = b[key + "_min"], b[key + "_max"]
            if want_hi is not None and lo is not None and lo > want_hi:
                return False
            if want_lo is not None and hi is not None and hi < want_lo:
                return False
        return True

    @staticmethod
    def _constraint_variables(constraints: dict) -> set:
        """
        Extract the variable names from constraint keys like
        "chlorophyll<=" or "pressure>=".
        """
        # the shortest name wins, so "<=" is not read as "<"
        pattern = re.compile(r"(.*?)(>=|<=|!=|=~|>|<|=)")
        return {m[1] for key in constraints if (m := pattern.fullmatch(key))}

    def _missing_constraint_variables(self, dataset_id: str) -> set:
        """
        Return constrained variable names that `dataset_id` does not carry.

        ERDDAP rejects queries constraining a variable the dataset lacks
        (400 Unrecognized constraint variable), and no row of such a
        dataset could satisfy the constraint anyway, so callers skip the
        dataset when this is non-empty. If the variable list cannot be
        fetched, nothing is reported missing and the server gets to decide.
        """
        wanted = self._constraint_variables(self.extra_constraints)
        available = wanted and self.get_dataset_variables(dataset_id)
        return wanted - available if available else set()

    def _request_variables(self, dataset_id: str) -> Optional[list]:
        """Variables to request from dataset_id; None requests all of them."""
        return None

    def get_dataset_url(
        self,
        dataset_id: str,
        time_start: Optional[datetime] = None,
        time_end: Optional[datetime] = None,
    ) -> str:
        """
        Build the download URL for a dataset with optional time constraints,
        the extra constraints from the config, and the variables chosen by
        _request_variables().
        """
        self._erddap._dataset_id = dataset_id
        self._erddap.variables = self._request_variables(dataset_id)
        self._erddap.constraints = {}

        constraints = {}
        if time_start is not None:
            constraints["time>="] = time_start.strftime(ERDDAP_TS_FMT)
        if time_end is not None:
            constraints["time<="] = time_end.strftime(ERDDAP_TS_FMT)
        constraints.update(self.extra_constraints)

        # pass constraints explicitly, even as an empty dict, so that erddapy
        # does not fall back to stale self.constraints from a previous call
        return self._erddap.get_download_url(
            response=self.response_format, constraints=constraints
        )

    def _info(self, dataset_id: str) -> pd.DataFrame:
        """Return the info table of dataset_id from the ERDDAP info endpoint."""
        url = self._erddap.get_info_url(dataset_id=dataset_id, response="csv")
        return pd.read_csv(urlopen(url))

    @staticmethod
    def _global_time(info: pd.DataFrame, attr: str, fmts=(ERDDAP_TS_FMT,)):
        """Parse the NC_GLOBAL attribute attr of an info table as a UTC
        datetime; None if it is missing or in none of the formats fmts."""
        rows = info[
            (info["Variable Name"] == "NC_GLOBAL") & (info["Attribute Name"] == attr)
        ]
        for fmt in fmts if not rows.empty else ():
            try:
                raw = rows["Value"].iloc[0]
                return datetime.strptime(raw, fmt).replace(tzinfo=timezone.utc)
            except (ValueError, TypeError):
                continue
        return None

    def get_server_timestamp(self, dataset_id: str) -> Optional[datetime]:
        """Fetch last-modified timestamp from the ERDDAP info endpoint."""
        try:
            info = self._info(dataset_id)
        except Exception as exc:
            logging.warning("Could not fetch info for %s: %s", dataset_id, exc)
            return None
        for attr in ("date_modified", "date_created", "date_issued"):
            ts = self._global_time(info, attr)
            if ts is not None:
                return ts
        return None

    def get_dataset_variables(self, dataset_id: str) -> set:
        """
        Return the set of variable names available in `dataset_id` by
        querying the ERDDAP info endpoint; an empty set on failure, so
        callers can decide whether to proceed or skip.
        """
        try:
            info = self._info(dataset_id)
            return set(info.loc[info["Row Type"] == "variable", "Variable Name"])
        except Exception as exc:
            logging.warning("%s: could not fetch variable list: %s", dataset_id, exc)
            return set()

    def _get_dataset_time_range(
        self, dataset_id: str
    ) -> Optional[Tuple[datetime, datetime]]:
        """Return (min_time, max_time) from NC_GLOBAL of the info endpoint."""
        try:
            info = self._info(dataset_id)
        except Exception as exc:
            logging.warning("Could not fetch time range for %s: %s", dataset_id, exc)
            return None
        fmts = (ERDDAP_TS_FMT, "%Y-%m-%dT%H:%M:%S.%fZ", "%Y-%m-%d")
        t_start, t_end = (
            self._global_time(info, f"time_coverage_{s}", fmts)
            for s in ("start", "end")
        )
        if t_start is None or t_end is None:
            logging.warning("%s: time_coverage_start/end missing.", dataset_id)
            return None
        return t_start, t_end

    # ------------------------------------------------------------------ #
    # Sync                                                               #
    # ------------------------------------------------------------------ #

    def download(self) -> tuple:
        """Run the incremental sync of the server's datasets; return the
        (completed, failed) counts."""
        logging.info("Querying %s for dataset IDs...", self.server_url)
        try:
            dataset_ids = self.list_dataset_ids()
        except Exception as exc:
            logging.error("Failed to fetch dataset catalogue: %s", exc)
            return 0, 0
        if not dataset_ids:
            logging.info("No datasets found on the server.")
            return 0, 0
        logging.info("Found %d dataset(s).", len(dataset_ids))

        to_download, skipped_current, skipped_no_ts, skipped_bounds = (
            self._build_download_queue(dataset_ids)
        )
        summary = (
            f"{len(to_download)} file(s) to download, {skipped_current} already "
            f"current, {skipped_bounds} outside constraint bounds, "
            f"{skipped_no_ts} skipped (no server timestamp)"
        )
        if self.dryrun:
            mode = "sync mode (timestamp check)" if self.sync else "download-only mode"
            logging.info("Dry run [%s]: %s.", mode, summary)
            for ds in to_download[:10]:
                logging.info("  %s.parquet", ds)
            if len(to_download) > 10:
                logging.info("  ... and %d more.", len(to_download) - 10)
            return len(to_download), 0
        logging.info("%s.", summary)

        completed = 0
        for i, dataset_id in enumerate(to_download, 1):
            logging.info("[%d/%d] %s", i, len(to_download), dataset_id)
            completed += bool(
                self._download_one(dataset_id, self._local_path(dataset_id))
            )
        failed = len(to_download) - completed
        logging.info(
            "Sync complete. Downloaded: %d, Failed: %d, Already current: %d.",
            completed,
            failed,
            skipped_current,
        )
        return completed, failed

    def _build_download_queue(self, dataset_ids: list) -> tuple:
        """
        Decide which datasets need downloading.
        Returns (to_download, skipped_current, skipped_no_ts, skipped_bounds).
        Datasets whose catalogue bounds cannot match the constraints are
        dropped first (no requests needed), regardless of overwrite/sync.
        - overwrite=True -> queue everything
        - sync=False   ->   queue only files missing locally
        - sync=True    ->   compare server vs local timestamps
        """
        to_download = []
        skipped_current = skipped_no_ts = skipped_bounds = 0
        n = len(dataset_ids)
        if self.sync:
            logging.info("Checking %d dataset(s) against server timestamps...", n)

        def log(msg, *args, level=logging.INFO):
            logging.log(level, "  [%d/%d] %s: " + msg, i, n, dataset_id, *args)

        for i, dataset_id in enumerate(dataset_ids, 1):
            if not self._intersects_constraints(dataset_id):
                skipped_bounds += 1
                log("outside constraint bounds - skipped")
                continue

            local_ts = self._local_timestamp(self._local_path(dataset_id))
            if self.overwrite or local_ts is None:
                to_download.append(dataset_id)
                if self.sync:
                    log(
                        "overwrite - queued"
                        if self.overwrite
                        else "not found locally - queued"
                    )
            elif not self.sync:
                skipped_current += 1
            elif (server_ts := self.get_server_timestamp(dataset_id)) is None:
                log("no server timestamp - skipped", level=logging.WARNING)
                skipped_no_ts += 1
            elif server_ts > local_ts:
                log(
                    "server newer (%s > %s) - queued", server_ts.date(), local_ts.date()
                )
                to_download.append(dataset_id)
            else:
                log("up to date (%s) - skipped", local_ts.date())
                skipped_current += 1

        return to_download, skipped_current, skipped_no_ts, skipped_bounds

    # ------------------------------------------------------------------ #
    # Chunked download of one dataset                                    #
    # ------------------------------------------------------------------ #

    def _download_file_with_retry(self, url, local_path, on_first_byte=None) -> None:
        """
        Wraps _download_file with retry logic for transient HTTP and network errors.
        """
        for attempt in range(MAX_RETRIES + 1):
            try:
                return self._download_file(
                    url, local_path, on_first_byte=on_first_byte, timeout=HTTP_TIMEOUT
                )
            except (
                HTTPError,
                ChunkedEncodingError,
                RequestsConnectionError,
                ReadTimeout,
            ) as exc:
                status = _http_status(exc)
                if isinstance(exc, HTTPError) and status not in RETRY_STATUS_CODES:
                    raise
                if attempt == MAX_RETRIES:
                    raise
                logging.warning(
                    "%s%s - retrying in %ds (attempt %d/%d): %s",
                    type(exc).__name__,
                    f" (HTTP {status})" if status else "",
                    RETRY_BACKOFF[attempt],
                    attempt + 1,
                    MAX_RETRIES,
                    url,
                )
                time.sleep(RETRY_BACKOFF[attempt])

    def _download_one(self, dataset_id: str, local_path) -> bool:
        """Download one dataset to `local_path` using parallel chunking."""
        # the catalogue bounds cached by list_dataset_ids() usually cover
        # this; the info endpoint is only asked when they don't
        b = self._dataset_bounds.get(dataset_id, {})
        if b.get("t_min") is not None and b.get("t_max") is not None:
            time_range = (b["t_min"], b["t_max"])
        else:
            time_range = self._get_dataset_time_range(dataset_id)
        if time_range is None:
            logging.error("%s: cannot determine time range for chunking.", dataset_id)
            return False

        t_start = max(time_range[0], self.time_start or time_range[0])
        t_end = min(time_range[1], self.time_end or time_range[1])
        if t_start >= t_end:
            logging.info(
                "%s: dataset time range is outside the requested "
                "constraint window - skipping.",
                dataset_id,
            )
            return True

        # a constraint like chlorophyll<=20 can only ever match rows where
        # the variable exists, so a dataset that lacks it has no matching
        # data by definition (ERDDAP would reject the query with a 400)
        missing = self._missing_constraint_variables(dataset_id)
        if missing:
            logging.info(
                "%s: constrained variable(s) %s not in dataset - skipping.",
                dataset_id,
                ", ".join(sorted(missing)),
            )
            return True

        for chunk_hours in CHUNK_SCHEDULE_HOURS:
            windows = self._split_window(t_start, t_end, chunk_hours=chunk_hours)
            logging.info(
                "%s: %d x %dh chunk(s) (%s - %s).",
                dataset_id,
                len(windows),
                chunk_hours,
                t_start.date(),
                t_end.date(),
            )
            tmp_dir = self.input_path / TMP_CHUNKS_DIR / dataset_id
            tmp_dir.mkdir(parents=True, exist_ok=True)
            try:
                ok, got_413 = self._download_chunks_parallel(
                    dataset_id, windows, tmp_dir, local_path
                )
            finally:
                shutil.rmtree(tmp_dir, ignore_errors=True)
            if ok or not got_413:
                return ok
            logging.warning(
                "%s: still getting 413 at %dh chunks, trying smaller.",
                dataset_id,
                chunk_hours,
            )

        logging.error(
            "%s: 413 at minimum chunk size (%dh). Cannot reduce further.",
            dataset_id,
            CHUNK_SCHEDULE_HOURS[-1],
        )
        return False

    def _download_chunks_parallel(
        self,
        dataset_id: str,
        windows: List[Tuple[datetime, datetime]],
        tmp_dir,
        local_path,
    ) -> Tuple[bool, bool]:
        """
        Download `windows` as parallel chunks using a first-byte gate and
        merge them into local_path; return (success, got a 413).

        Multiple chunks stream in parallel, but only one is in ERDDAP's heavy
        build phase at a time. See FirstByteGate.
        """
        chunk_jobs = []
        for i, (ws, we) in enumerate(windows):
            url = self._safe_get_url(dataset_id, time_start=ws, time_end=we)
            if url is not None:
                chunk_jobs.append(
                    (url, Path(tmp_dir) / f"{dataset_id}_chunk_{i:04d}.parquet")
                )
        if not chunk_jobs:
            logging.error("%s: no valid chunk URLs.", dataset_id)
            return False, False

        if self.gated_parallel_download:
            gate = FirstByteGate()
        else:
            gate = NoOpGate()
            logging.info(
                "%s: gated_parallel_download=False - chunks requested without "
                "the first-byte gate.",
                dataset_id,
            )

        # each outcome is logged in the worker thread, when it happens; the
        # as_completed loop below only tallies results
        def _worker(url: str, path: Path, on_gate_release: Callable) -> None:
            try:
                self._download_file_with_retry(url, path, on_first_byte=on_gate_release)
            except Exception as exc:
                status = _http_status(exc)
                if status == 404:
                    logging.info(
                        "%s: empty window (404, no data) - skipped.", path.name
                    )
                elif status == 413:
                    logging.warning(
                        "%s: returned 413 - need smaller chunks.", path.name
                    )
                else:
                    logging.error("%s: failed: %s", path.name, exc)
                raise
            finally:
                on_gate_release()

        chunk_files = []
        failed_chunks = empty_chunks = 0
        got_413 = False
        with ThreadPoolExecutor(max_workers=self.num_threads) as executor:
            future_to_path = {}
            for url, chunk_path in chunk_jobs:
                future = executor.submit(_worker, url, chunk_path, gate.make_callback())
                future_to_path[future] = chunk_path
                gate.wait()
            for future in as_completed(future_to_path):
                exc = future.exception()
                if exc is None:
                    chunk_files.append(future_to_path[future])
                elif _http_status(exc) == 404:
                    empty_chunks += 1
                else:
                    got_413 = got_413 or _http_status(exc) == 413
                    failed_chunks += 1

        if not chunk_files:
            if failed_chunks == 0 and empty_chunks:
                # every window came back 404: nothing in this dataset matches
                # the constraints; a skip, not a failure
                logging.warning(
                    "%s: no data matches the requested constraints "
                    "(%d empty window(s)).",
                    dataset_id,
                    empty_chunks,
                )
                return True, got_413
            logging.error("%s: no chunks downloaded.", dataset_id)
            return False, got_413
        if failed_chunks:
            logging.error(
                "%s: %d/%d chunk(s) failed - aborting merge. No partial file written.",
                dataset_id,
                failed_chunks,
                len(chunk_jobs),
            )
            return False, got_413

        if empty_chunks:
            logging.info(
                "%s: %d empty window(s) skipped (404, no data).",
                dataset_id,
                empty_chunks,
            )
        logging.info("%s: merging %d chunk(s)...", dataset_id, len(chunk_files))
        return self._merge_chunks(sorted(chunk_files), local_path, dataset_id), got_413

    def _merge_chunks(
        self, chunk_files: List[Path], local_path, dataset_id: str
    ) -> bool:
        """Concatenate sorted chunk parquet files into a single output file."""
        try:
            merged = pd.concat(
                [pd.read_parquet(f) for f in chunk_files], ignore_index=True
            )
            if "time" in merged.columns:
                merged = merged.sort_values("time").reset_index(drop=True)
            merged.to_parquet(local_path, index=False)
            return True
        except Exception as exc:
            logging.error("%s: merge failed: %s", dataset_id, exc)
            return False

    def _filter_datasets(self, dataset_ids: list) -> list:
        """Default is no operation. Subclasses override this to filter the list."""
        return dataset_ids

    def _safe_get_url(
        self, dataset_id, time_start=None, time_end=None
    ) -> Optional[str]:
        """Build the download URL, returning None on failure."""
        try:
            return self.get_dataset_url(dataset_id, time_start, time_end)
        except Exception as exc:
            logging.warning(
                "Could not build URL for %s: %s - skipping.", dataset_id, exc
            )
            return None

    def _local_path(self, dataset_id: str) -> Path:
        """Return the local parquet file path for `dataset_id`."""
        return self.input_path / f"{dataset_id}.parquet"

    @staticmethod
    def _split_window(
        t_start: datetime, t_end: datetime, chunk_hours: int = 24
    ) -> List[Tuple[datetime, datetime]]:
        """Split [t_start, t_end] into windows of *chunk_hours* hours."""
        delta = timedelta(hours=chunk_hours)
        starts = []
        while t_start < t_end:
            starts.append(t_start)
            t_start += delta
        return [(s, min(s + delta, t_end)) for s in starts]

    @staticmethod
    def _local_timestamp(local_path) -> Optional[datetime]:
        """Return filesystem mtime as UTC datetime, or None."""
        local_path = Path(local_path)
        if not local_path.is_file():
            return None
        return datetime.fromtimestamp(local_path.stat().st_mtime, tz=timezone.utc)
