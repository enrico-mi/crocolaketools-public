#!/usr/bin/env python3

## @file merge_crocolake.py
#
#
## @author Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Wed 30 Oct 2024

##########################################################################
import logging
from pathlib import Path

from crocolaketools.loader.loader import Loader
from dask.distributed import Client

from crocolaketools.config import config_paths as cfgp
from crocolaketools.config.crocolake_symlinks import generate_crocolake_symlinks
from scripts import _cli

##########################################################################


# ------------------------------------------------------------------------------#
def configure_logging(log_file, debug=False):
    """Configure logging

    Args:
    log_file  -- file to save log to
    debug     -- if True, log debug info
    """
    logging.basicConfig(
        level=logging.DEBUG if debug else logging.INFO,
        format="%(asctime)s - %(levelname)s - "
        + ("%(lineno)d - " if debug else "")
        + "%(message)s",
        handlers=[logging.FileHandler(log_file, mode="w"), logging.StreamHandler()],
    )
    logging.info("Starting execution.")


# ------------------------------------------------------------------------------#
#: dask_cluster.yaml key for the merge, shared by PHY and BGC
CLUSTER_KEY = "CROCOLAKE"
#: cluster used when dask_cluster.yaml has no CROCOLAKE entry
FALLBACK_CLUSTER = {"n_workers": 1, "threads_per_worker": 1}


def get_cluster_config():
    """Dask cluster settings for merging CrocoLake.

    Reads CROCOLAKE from dask_cluster.yaml. Config directories without it get
    one worker with one thread, with a warning.
    """
    try:
        return cfgp.get_config_cluster_db_dict(CLUSTER_KEY)
    except KeyError:
        cluster_file = cfgp.get_config_cluster_file()
        logging.warning(
            f"{CLUSTER_KEY} not found in {cluster_file}; using {FALLBACK_CLUSTER}. "
            f"Add a {CLUSTER_KEY} entry sized for the merge."
        )
        return dict(FALLBACK_CLUSTER)


# ------------------------------------------------------------------------------#
def get_log_file(outdir, croco_name):
    """Path of the log file: next to outdir, not inside it.

    to_parquet(overwrite=True) empties outdir, so a log inside it would be
    deleted at the start of the write.
    """
    log_dir = Path(outdir).resolve().parent
    log_dir.mkdir(parents=True, exist_ok=True)
    return str(log_dir / (croco_name + ".log"))


# ------------------------------------------------------------------------------#
def merge_crocolake(db_type, croco_path, outdir, croco_name):
    """Read existing CrocoLake made of individual sub databases and merge into unique database

    Args:
    db_type     --  PHY or BGC
    croco_path  --  path to existing CrocoLake
    outdir      --  path to output the merged CrocoLake
    croco_name  --  name of merged CrocoLake
    """

    client = Client(**get_cluster_config())

    logging.info("Client dashboard address: %s", client.dashboard_link)
    logging.info("Client scheduler address: %s", client.scheduler.address)

    # the loader concatenates db_rootpath with strings, so it must not be a
    # pathlib.Path (get_config_paths_field returns one)
    crocoloader = Loader(db_type=db_type, db_rootpath=str(croco_path))
    print("getting dataframe")
    ddf = crocoloader.get_dataframe()
    crocoloader.add_units_to_schema()
    ddf = ddf.repartition(partition_size="300MB")

    Path(outdir).mkdir(parents=True, exist_ok=True)

    print("writing parquet")
    ddf.to_parquet(
        outdir,
        engine="pyarrow",
        name_function=lambda x: f"{croco_name}_{x:04d}.parquet",
        append=False,
        overwrite=True,
        write_metadata_file=True,
        write_index=False,
        schema=crocoloader.global_schema,
    )

    client.shutdown()


# ------------------------------------------------------------------------------#
def main():
    args, use_config = _cli.parse_args(
        "Script to merge CrocoLake into one parquet database",
        {
            "-d": "CrocoLake type (PHY or BGC)",
            "-i": "Path to the CrocoLake symlink directory (default: ln_path in datasets.yaml)",
            "-o": "Destination for merged CrocoLake (required with -i; default: outdir_pq in datasets.yaml)",
            "-f": "Basename for output files",
        },
        {"-d": {"required": True}, "-f": "merge_crocolake_out"},
        inputs=("-i", ["-o"]),
        outputs_required=True,
    )

    db_type = args.d.upper()
    if db_type not in ("PHY", "BGC"):
        raise ValueError("CrocoLake type must be PHY or BGC.")

    if use_config:
        print("Using configuration from datasets.yaml")
        print("Generating symlinks for CrocoLake data...")
        # raises if the links cannot be rebuilt, so the merge does not run
        generate_crocolake_symlinks(db_type)

        db_key = "CROCOLAKE_" + db_type
        # resolve_config_path already returns an absolute, normalised path;
        # ln_path is the `current` symlink dir, so it must not be dereferenced
        args.i = cfgp.get_config_paths_field(db_key, "ln_path")
        args.o = cfgp.get_config_paths_field(db_key, "outdir_pq")
        args.f = cfgp.get_config_paths_db_dict(db_key)["fname_pq"]

    # Configure logging
    configure_logging(get_log_file(args.o, args.f))

    logging.info("CrocoLake type (PHY or BGC):  %s", args.d)
    logging.info("Path to CrocoLake:            %s", args.i)
    logging.info("Merged CrocoLake output path: %s", args.o)
    logging.info("Basename for output files:    %s", args.f)

    merge_crocolake(db_type, args.i, args.o, args.f)


##########################################################################

if __name__ == "__main__":
    _cli.run(main, __file__)
