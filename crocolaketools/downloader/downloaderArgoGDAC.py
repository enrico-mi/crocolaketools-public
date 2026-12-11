#!/usr/bin/env python3

## @file argo_download.py
#
#
## @author Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Tue 03 Sep 2024

##########################################################################
import time
from warnings import simplefilter

import pandas as pd

from crocolaketools.config import config_paths as cfgp
from crocolaketools.downloader import argo_tools as at
from crocolaketools.downloader.downloader import Downloader

# ignore pandas "educational" performance warnings
simplefilter(action="ignore", category=pd.errors.PerformanceWarning)
##########################################################################

#: Download processes per database when datasets.yaml does not say.
DEFAULT_NUM_PROCS = 36


class DownloaderArgoGDAC(Downloader):
    """class DownloaderArgoGDAC: methods to generate mirror of Argo's GDAC
    profile files
    """

    def __init__(self):
        # the GDAC paths are passed to argo_download, not read from a config
        pass

    def argo_download(self, gdac_path, outdir_nc, db_names, dryrun_flag, nproc=None):
        """Mirror the GDAC profile files for each requested database type.

        Returns the lists of PHY and BGC files and the PHY and BGC metadata.

        nproc -- download processes per database type
                 (default: num_procs in datasets.yaml, else 36; always 1 for a
                 dry run, which downloads nothing)
        """
        out = {"PHY": ([], []), "BGC": ([], [])}
        for db_name in (name.upper() for name in db_names):
            start_time = time.time()
            print("Database " + db_name + "...")

            if dryrun_flag:
                db_nproc = 1
            elif nproc is not None:
                db_nproc = nproc
            else:
                db_nproc = cfgp.get_config_paths_db_dict("ARGO-GDAC_" + db_name).get(
                    "num_procs", DEFAULT_NUM_PROCS
                )
            print("Download processes for " + db_name + ": " + str(db_nproc))

            _, metadata, wmos_fp = at.argo_gdac(
                gdac_path=gdac_path,
                dataset=db_name,
                save_to=outdir_nc,
                download_individual_profs=False,
                skip_downloads=False,
                dryrun=dryrun_flag,
                overwrite_profiles=True,
                NPROC=db_nproc,
                verbose=True,
                checktime=dryrun_flag,
            )
            out[db_name] = (list(wmos_fp), metadata)
            print("done.")
            print(f"Time to download {db_name} database: {time.time() - start_time}")

        return out["PHY"][0], out["BGC"][0], out["PHY"][1], out["BGC"][1]
