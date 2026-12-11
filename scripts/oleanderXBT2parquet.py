#!/usr/bin/env python3

## @file oleanderXBT2parquet.py
#
# Script to convert OleanderXBT NetCDF files to CROCOLAKE-compliant Parquet format
#
## @author David Nady <davidnady4yad@gmail.com>
## @date Wed 16 Jul 2025

##########################################################################
from dask.distributed import Client

from crocolaketools.config import config_paths as cfgp
from crocolaketools.converter.converterOleanderXBT import ConverterOleanderXBT
from scripts import _cli
from scripts._cli import print

##########################################################################


def oleanderXBT2parquet(
    oleanderXBT_path=None, outdir_pqt=None, fname_pq=None, use_config_file=None
):
    client = Client(**cfgp.get_config_cluster_db_dict("OLEANDER_XBT"))
    paths = {"input_path": oleanderXBT_path, "outdir_pq": outdir_pqt}
    paths["fname_pq"] = fname_pq
    converter = _cli.make_converter(
        ConverterOleanderXBT, "OleanderXBT", "PHY", use_config_file, **paths
    )
    print("Converting PHY files to parquet...")
    converter.convert()
    print("PHY files converted to parquet.")
    del converter
    print("done.")
    client.shutdown()


##########################################################################
def main():
    args, use_config = _cli.parse_converter_args(
        "OleanderXBT data", "demo_OLEANDERXBT.parquet"
    )
    oleanderXBT2parquet(args.i, args.o, args.f, use_config)


##########################################################################
if __name__ == "__main__":
    _cli.run(main, __file__)
