#!/usr/bin/env python3

## @file saildrones2parquet.py
#
# Script to convert Saildrone NetCDF files to CROCOLAKE-compliant Parquet format
#
## @author David Nady <davidnady4yad@gmail.com>
## @date Sat 18 Apr 2025

##########################################################################
from dask.distributed import Client

from crocolaketools.config import config_paths as cfgp
from crocolaketools.converter.converterSaildrones import ConverterSaildrones
from scripts import _cli
from scripts._cli import print

##########################################################################


def saildrones2parquet(
    saildrones_path=None, outdir_pqt=None, fname_pq=None, use_config_file=None
):
    paths = {"input_path": saildrones_path, "outdir_pq": outdir_pqt}
    paths.update(fname_pq=fname_pq, tmp_path="./tmp_saildrones/")
    for db_type in ("PHY", "BGC"):
        print(f"Working on {db_type} files...")
        # a new client per type forces dask to free the memory
        client = Client(**cfgp.get_config_cluster_db_dict("SAILDRONES"))
        converter = _cli.make_converter(
            ConverterSaildrones, "Saildrones", db_type, use_config_file, **paths
        )
        print(f"Converting {db_type} files to parquet...")
        converter.convert()
        print(f"{db_type} files converted to parquet.")
        del converter
        print("done.")
        client.shutdown()


##########################################################################
def main():
    args, use_config = _cli.parse_converter_args(
        "Saildrones data", "demo_SAILDRONES.parquet"
    )
    saildrones2parquet(args.i, args.o, args.f, use_config)


##########################################################################
if __name__ == "__main__":
    _cli.run(main, __file__)
