##########################################################################
import multiprocessing
import time
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
import requests
import urllib3
from dateutil.parser import parse as parsedate

from crocolaketools.downloader.downloader import first_reachable_url

##########################################################################

#: GDAC mirrors, in the order they are tried.
GDAC_MIRRORS = (
    "https://data-argo.ifremer.fr/",
    "https://www.usgodae.org/ftp/outgoing/argo/",
)

#: index file and per-float file suffix of each dataset
GDAC_INDEX = {
    "bgc": ("argo_synthetic-profile_index.txt", "_Sprof.nc"),
    "phy": ("ar_index_global_prof.txt", "_prof.nc"),
}


def get_gdac_url(mirrors=GDAC_MIRRORS, timeout=10):
    """Return the root URL of the first reachable GDAC mirror.

    Arguments:
        mirrors: root URLs to try, in order
        timeout: seconds to wait for each mirror's response

    Raises RuntimeError if none of them answer, rather than letting the caller
    start a download against a dead host.
    """
    return first_reachable_url(mirrors, timeout=timeout)


def argo_gdac(
    gdac_path="./",
    dataset="bgc",
    lat_range=None,
    lon_range=None,
    start_date=None,
    end_date=None,
    sensors=None,
    floats=None,
    overwrite_profiles=False,
    skip_downloads=True,
    download_individual_profs=False,
    save_to=None,
    verbose=True,
    dryrun=False,
    dac_url_root=None,
    checktime=True,
    NPROC=1,
):
    """Downloads GDAC Sprof index file, then selects float profiles based on criteria.
      Either returns information on profiles and floats (if skip_downloads=True) or downloads them (if False).

      Arguments:
          lat_range: None, to select all latitudes
                     or [lower, upper] within -90 to 90 (selection is inclusive)
          lon_range: None, to select all longitudes
                     or [lower, upper] within either -180 to 180 or 0 to 360 (selection is inclusive)
                     NOTE: longitude range is allowed to cross -180/180 or 0/360
          start_date: None or datetime object
          end_date:   None or datetime object
          sensors: None, to select profiles with any combination of sensors
                   or string or list of strings to specify required sensors
                   > note that common options include PRES, TEMP, PSAL, DOXY, CHLA, BBP700,
                                                      PH_IN_SITU_TOTAL, and NITRATE
          floats: None, to select any floats matching other criteria
                  or int or list of ints specifying floats' WMOID numbers
          overwrite_profiles: False to keep existing downloaded profile files, or True to download new files
          skip_downloads: True to skip download and return: (<list of WMOIDs>, <DataFrame of index file subset>)
                         or False to download those profiles
          download_individual_profs: not supported; one file per float is downloaded
          save_to: string to specify directory path for profile downloads
          verbose: True to announce progress, or False to stay silent
          dryrun: If True, returns list of filenames that would be downloaded, without
                  downloading them (note that it requires skip_downloads=False)
          checktime: download files from repository only if they are newer than files
                    on disk (overwrite flag is neglected if true)
          dac_url_root: root directory to download/copy data from
          NPROC: number of processors to use to donwload argo files

    returns:
          wmoids: array containing the WMO identifiers of the floats of the downloaded profiles
          gdac_index_subset: dataframe with metadata of the profiles
          all_local_fnames: (optional) list of paths to the downloaded *_prof or *_Sprof files
    """
    if download_individual_profs:
        raise NotImplementedError("Only one file per float can be downloaded.")
    if dryrun and not checktime:
        print(
            "Even if you selected dryrun, the GDAC index file is going to be "
            "updated to get the most recent data: this might take a while as the "
            "index file is more than 200 MB large.\n"
            "If you want to skip updating the index, set checktime=False."
        )

    print("gdac_path:\n" + str(gdac_path))
    dataset = dataset.lower()
    if dataset not in GDAC_INDEX:
        raise ValueError("Dataset variable must be set to bgc or phy.")
    gdac_name, prof_ext = GDAC_INDEX[dataset]

    gdac_path = Path(gdac_path)
    if not (gdac_path / gdac_name).is_file():
        print(
            f"{gdac_name} not found in {gdac_path}. Downloading it if dryrun set to false."
        )
        gdac_path.mkdir(parents=True, exist_ok=True)
    if not dryrun:
        download_file(
            (get_gdac_url(), gdac_name, gdac_path, True, verbose, checktime, None)
        )

    gdac_index = pd.read_csv(
        gdac_path / gdac_name,
        delimiter=",",
        header=8,
        parse_dates=["date", "date_update"],
        date_format="%Y%m%d%H%M%S",
    )

    # file name convention
    # [institution ('aoml', 'coriolis', etc)] / [wmo_id] / profiles / [real time ('R') or delayed ('D') mode + wmo_id + cycle number + eventual descending profile ('D')] + .nc
    parts = gdac_index["file"].str.extract(
        r"([a-z]*/[0-9]*/)profiles/([A-Z]*([0-9]*)_([0-9]*)[A-Z]*.nc)"
    )
    gdac_index["wmoid"] = parts[2].astype(int)
    gdac_index["filepath_main"] = parts[0]
    gdac_index["filepath"] = parts[0] + "profiles/"
    gdac_index["filename"] = parts[1]
    gdac_index["cycle"] = parts[3].astype(int)

    # Subset profiles based on time and space criteria
    lat_range = lat_range or [-90.0, 90.0]
    lon_range = [x - 360 if x > 180 else x for x in lon_range or [-180.0, 180.0]]
    lon = gdac_index["longitude"]
    mask = gdac_index["latitude"].between(*lat_range) & gdac_index["date"].between(
        start_date or datetime(1900, 1, 1), end_date or datetime(2200, 1, 1)
    )
    if lon_range[1] >= lon_range[0]:  # range does not cross -180/180 or 0/360
        mask &= lon.between(*lon_range)
    else:
        mask &= (lon >= lon_range[0]) | (lon <= lon_range[1])
    if floats is not None:
        mask &= gdac_index["wmoid"].isin(floats if type(floats) is list else [floats])
    for sensor in [] if sensors is None else np.atleast_1d(sensors):
        mask &= gdac_index["parameters"].str.contains(sensor, na=False)
    gdac_index_subset = gdac_index.loc[mask, :]

    # There seems to be floats that change management (e.g. from coriolis to
    # bodc), the path is then unique but not the WMO ID
    wmoid_filepaths, unique_idx = np.unique(
        gdac_index_subset["filepath_main"], return_index=True
    )
    wmoids = gdac_index_subset.iloc[unique_idx]["wmoid"].to_numpy()
    if skip_downloads:
        return wmoids, gdac_index_subset

    if dac_url_root is None:
        dac_url_root = get_gdac_url() + "dac/"
    jobs = []  # (url, filename, local directory)
    all_local_fnames = []
    for wmoid, wmoid_filepath in zip(wmoids, wmoid_filepaths):
        localpath = Path(save_to, wmoid_filepath)
        localpath.mkdir(parents=True, exist_ok=True)
        filename = str(wmoid) + prof_ext
        all_local_fnames.append(localpath / filename)
        if checktime and more_recent(localpath / filename, wmoid, gdac_index_subset):
            if verbose:
                continue
        jobs.append((dac_url_root + wmoid_filepath, filename, localpath))

    if dryrun:
        existing_fnames = [path for path in all_local_fnames if path.exists()]
        if verbose:
            print(
                "Dryrun: no files are downloaded. The following files are"
                " already on disk and this list will be returned:"
            )
            print(existing_fnames)
        return wmoids, gdac_index_subset, existing_fnames

    nproc = max(1, min(NPROC, 100, len(jobs)))
    print("nb_to_download: " + str(len(jobs)) + ", processes: " + str(nproc))
    if nproc == 1:
        for job in jobs:
            download_file((*job, overwrite_profiles, verbose, checktime, None))
    else:
        size = -(-len(jobs) // nproc)
        args_download = [
            (rank, overwrite_profiles, verbose, checktime, *zip(*jobs[i : i + size]))
            for rank, i in enumerate(range(0, len(jobs), size))
        ]
        with multiprocessing.Pool(processes=nproc) as pool_obj:
            pool_obj.starmap(download_file_mp, args_download)

    if verbose:
        print("All requested files have been downloaded.")
    return wmoids, gdac_index_subset, all_local_fnames


# ------------------------------------------------------------------------------#
def get_func(url, stream=True):
    """Request url (GDAC path to profile file), retrying while the connection
    fails; returns the response, or None on any other error"""
    while True:
        try:
            return requests.get(url, stream=stream, auth=None, verify=False)
        except requests.exceptions.ConnectionError as error_tag:
            print("Error connecting:", error_tag)
            time.sleep(1)
        except Exception as e:
            print("Request failed:", e)
            return None


def get_time_url(url):
    """Get the most recent modification time of the url"""
    try:
        return parsedate(requests.head(url).headers["last-modified"])
    except Exception as e:
        print("Request failed:", e)


# ------------------------------------------------------------------------------#
def download_file_mp(
    rank, overwrite_profiles, verbose, checktime, chunk_url, chunk_fname, chunk_saveto
):
    """Function for each process to loop over the files within its chunk

    Arguments:
    rank: process number
    chunk_url: chunk of url addresses to GDAC files
    chunk_fname: chunk of file names for downloaded files
    chunk_saveto: chunk of destination paths for downloaded files
    (other arguments as in argo_gdac function)
    """
    rank_str = "" if rank is None else f"#{rank}: "
    nb_downloads = len(chunk_fname)
    for f_idx, (url_path, filename, save_to) in enumerate(
        zip(chunk_url, chunk_fname, chunk_saveto)
    ):
        print(
            f"{rank_str}>>> ({round(f_idx * 100 / nb_downloads)}%) File {f_idx} of {nb_downloads}..."
        )
        download_file(
            [url_path, filename, save_to, overwrite_profiles, verbose, checktime, rank]
        )


# ------------------------------------------------------------------------------#
def download_file(args):
    """Downloads and saves a file from a given URL using HTTP protocol.

    Note: If '404 file not found' error returned, function will return without downloading anything.

    Arguments (compacted in args):
        url_path: root URL to download from including trailing slash ('/')
        filename: filename to download including suffix
        save_to: None (current directory) or directory path
        overwrite: False to leave existing files in place
                   or True to overwrite existing files (neglected if checktime is true)
        verbose: True to announce progress
                 or False to stay silent
        checktime: downloads file from url_path if they are newer than file on disk
                   (overwrite flag is neglected)
        rank: process number, or None
    """
    url_path, filename, save_to, overwrite, verbose, checktime, rank = args

    def log(msg):
        if verbose:
            print(("" if rank is None else f"#{rank}: ") + msg)

    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
    localfile = Path("." if save_to is None else save_to) / filename
    log(f">>>> Destination file: {localfile}.")

    try:
        if localfile.exists():
            if checktime:
                current_file_time = datetime.fromtimestamp(localfile.stat().st_mtime)
                new_file_time = get_time_url(url_path + filename)
                tz = new_file_time.tzinfo
                current_file_time = current_file_time.replace(tzinfo=tz).astimezone(tz)
                if not new_file_time > current_file_time:
                    log(
                        f">>> File {filename} at requested URL ({url_path}) is not "
                        "newer than file on disk and is not downloaded."
                    )
                    return
            elif not overwrite:
                log(f">>> File {filename} already exists. Leaving current version.")
                return
            else:
                log(
                    f">>> File {filename} already exists. Overwriting with new version."
                )

        url_dl = url_path + filename
        response = get_func(url_dl, stream=True)
        if response.status_code == 404:
            log(
                f">>> File {filename} returned 404 error during download (requested URL: {url_dl})."
            )
            return

        with open(localfile, "wb") as out_file:
            for chunk in response.iter_content(chunk_size=None):
                out_file.write(chunk)
        log(f">>> Successfully downloaded {filename}.")

    except Exception as e:
        print("The following error occurred:", e)
        log(
            f">>> An error occurred while trying to download {filename} from {url_path}."
        )


# ------------------------------------------------------------------------------#
def more_recent(local_filename, wmoid, gdac_index_subset):
    """Return True if the profile collection on disk is more recent than all
    single profiles in the index file for the given wmoid"""
    local_filename = Path(local_filename)
    if not local_filename.exists():
        return None
    current_file_time = datetime.fromtimestamp(local_filename.stat().st_mtime)
    ref_times = gdac_index_subset.loc[
        gdac_index_subset["wmoid"] == wmoid, "date_update"
    ]
    return all(date < current_file_time for date in ref_times)
