## @file _cli.py
#
# Command-line plumbing shared by the scripts: argument parsing, datasets.yaml
# handling and the user-defined converter configuration.

##########################################################################
import argparse
import functools
import os
from datetime import datetime
from warnings import simplefilter

import pandas as pd

from crocolaketools.config import config_paths as cfgp

# ignore pandas "educational" performance warnings
simplefilter(action="ignore", category=pd.errors.PerformanceWarning)

print = functools.partial(print, flush=True)


def parse_args(
    description, options, defaults={}, inputs=None, config=True, outputs_required=False
):
    """Build a parser and parse the command line.

    options maps each option's flags, a space-separated string, to its help;
    defaults maps flags to the option's default, or to a dict of add_argument
    keyword arguments. With config, adds --config and --config-dir and applies
    --config-dir. With inputs=(input_option, [path options]), also returns
    whether paths come from datasets.yaml (see cfgp.paths_from_config); with
    outputs_required, the path options must then be given with input_option.
    """
    parser = argparse.ArgumentParser(description=description)
    for flags, help in options.items():
        kwargs = defaults.get(flags)
        kwargs = kwargs if isinstance(kwargs, dict) else {"default": kwargs}
        parser.add_argument(*flags.split(), help=help, **kwargs)
    if config:
        cfgp.add_config_argument(parser)
        cfgp.add_config_dir_argument(parser)
    args = parser.parse_args()
    if config:
        cfgp.apply_config_dir_argument(args)
    if inputs is None:
        return args
    use_config = cfgp.paths_from_config(parser, args, *inputs)
    for option in inputs[1] if outputs_required and not use_config else []:
        if getattr(args, option.lstrip("-")) is None:
            parser.error(f"{option} is required with {inputs[0]}")
    return args, use_config


#: in the defaults of parse_args, makes an option a store_true flag
FLAG = {"action": "store_true"}


def parse_converter_args(what, fname, options={}, defaults={}, description=None):
    """Command line of a converter writing one database: -i (path to what),
    -o and -f (default fname). options and defaults add to or replace these,
    as in parse_args. Returns args and whether paths come from datasets.yaml."""
    options = {
        "-i": f"Path to {what}",
        "-o": "Destination path for parquet format database",
        "-f": "Basename for output files",
        **options,
    }
    what = what.removesuffix(" data")
    return parse_args(
        description or f"Script to convert {what} database to parquet",
        options,
        {"-f": fname, **defaults},
        inputs=("-i", ["-o"]),
    )


def parse_phy_bgc_args(what, fname):
    """Command line of a converter of the csv file what (default name fname)
    to a PHY and a BGC database."""
    options = {
        "-i": f"Path to {what}",
        "-n": f"Name of {what}",
        "--phy": "Destination path for physical-variables database",
        "--bgc": "Destination path for bgc-variables database",
        "-b": "Basename for output files",
    }
    args, use_config = parse_args(
        f"Script to convert {what} to parquet",
        options,
        {"-n": fname},
        inputs=("-i", ["--phy", "--bgc"]),
    )
    if args.b is not None or args.n != fname:
        raise ValueError("Please provide a basename for the output files.")
    return args, use_config


def make_converter(cls, db, db_type, use_config_file, **config):
    """Converter for db_type, from datasets.yaml if use_config_file, else from
    config (input_path, outdir_pq, fname_pq, ...)."""
    if use_config_file:
        print("Using configuration from datasets.yaml")
        return cls(db_type=db_type.lower())
    print("Using user-defined configuration")
    schema = f"./schemas/{db}/"
    config = {"outdir_schema": schema, "add_derived_vars": True, **config}
    return cls({"db": db, "db_type": db_type, "overwrite": False, **config})


def download_and_unzip(url, local_zip):
    """Download url to local_zip with a progress bar, extract it next to
    local_zip and delete it. A failed request is printed, not raised."""
    import requests, zipfile
    from tqdm import tqdm

    try:
        with requests.get(url, stream=True) as r:
            r.raise_for_status()
            total = int(r.headers.get("content-length", 0))
            bar = dict(desc=str(local_zip), total=total, unit="iB", unit_scale=True)
            with open(local_zip, "wb") as f, tqdm(**bar, unit_divisor=1024) as bar:
                for chunk in r.iter_content(chunk_size=8192):
                    bar.update(f.write(chunk))
    except requests.exceptions.RequestException as e:
        print(f"An error occurred: {e}")
    print("Unzipping dataset...")
    with zipfile.ZipFile(local_zip, "r") as zip_ref:
        zip_ref.extractall(os.path.dirname(local_zip))
    print("Cleaning up...")
    os.remove(local_zip)
    print("Database setup complete.")


def run(main, file):
    """Run main() between timestamps, as the scripts do when executed."""
    print(datetime.now(), end="\n\n")
    main()
    print(f"{os.path.basename(file)} executed successfully", end="\n\n")
    print(datetime.now())
    print(" ")
