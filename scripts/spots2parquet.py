#!/usr/bin/env python3

## @file spots2parquet.py
#
#
## @author Kalea Holdren <kalea.holdren@whoi.edu>
#
## @date Thurs 6 Aug 2026

##########################################################################
from dask.distributed import Client

from crocolaketools.config import config_paths as cfgp
from crocolaketools.converter.converterSPOTS import ConverterSPOTS
from scripts import _cli

##########################################################################


def spots2parquet(
    spots_path=None,
    spots_name=None,
    outdir_pqt_phy=None,
    outdir_pqt_bgc=None,
    fname_pq=None,
    use_config_file=None,
):
    """Convert SPOTS data to parquet format"""

    client = Client(**cfgp.get_config_cluster_db_dict("SPOTS"))
    print("Dask client dashboard link:", client.dashboard_link)
    paths = {"input_path": spots_path, "fname_pq": fname_pq}
    for db_type, outdir in (("PHY", outdir_pqt_phy), ("BGC", outdir_pqt_bgc)):
        converter = _cli.make_converter(
            ConverterSPOTS, "SPOTS", db_type, use_config_file, outdir_pq=outdir, **paths
        )
        converter.convert()
        del converter


# ------------------------------------------------------------------------------#
def main():
    args, use_config = _cli.parse_phy_bgc_args("SPOTS csv file", "spots.csv")
    spots2parquet(args.i, args.n, args.phy, args.bgc, args.b, use_config)


##########################################################################
if __name__ == "__main__":
    _cli.run(main, __file__)
