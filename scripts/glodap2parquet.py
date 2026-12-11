#!/usr/bin/env python3

## @file glodap2parquet.py
#
#
## @author Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Wed 30 Oct 2024

##########################################################################
from dask.distributed import Client

from crocolaketools.config import config_paths as cfgp
from crocolaketools.converter.converterGLODAP import ConverterGLODAP
from scripts import _cli

MASTER_FILE = "GLODAPv3_Merged_Master_File.csv"

##########################################################################


def glodap2parquet(
    glodap_path=None,
    glodap_name=None,
    outdir_pqt_phy=None,
    outdir_pqt_bgc=None,
    fname_pq=None,
    use_config_file=None,
):
    """Convert GLODAP data to parquet format"""

    client = Client(**cfgp.get_config_cluster_db_dict("GLODAP"))
    print("Dask client dashboard link:", client.dashboard_link)
    paths = {"input_path": glodap_path, "fname_pq": fname_pq}
    for db_type, outdir in (("PHY", outdir_pqt_phy), ("BGC", outdir_pqt_bgc)):
        converter = _cli.make_converter(
            ConverterGLODAP,
            "GLODAP",
            db_type,
            use_config_file,
            outdir_pq=outdir,
            **paths,
        )
        converter.convert(filenames=None if use_config_file else glodap_name)
        del converter
    client.shutdown()


# ------------------------------------------------------------------------------#
def main():
    args, use_config = _cli.parse_phy_bgc_args("GLODAP csv master file", MASTER_FILE)
    glodap2parquet(args.i, args.n, args.phy, args.bgc, args.b, use_config)


##########################################################################
if __name__ == "__main__":
    _cli.run(main, __file__)
