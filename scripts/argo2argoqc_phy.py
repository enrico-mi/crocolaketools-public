#!/usr/bin/env python3

## @file argo2argoqc_phy.py
#
# Subset the Argo PHY parquet database to QC-ed only data. argo2argoqc_bgc.py
# uses the functions here too.
#
## @author Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Wed 30 Oct 2024

##########################################################################
from dask.distributed import Client

from crocolaketools.config import config_paths as cfgp
from crocolaketools.converter.converterArgoQC import ConverterArgoQC
from scripts import _cli

##########################################################################


def argo2argoqc(db_type, argo_path, outdir_pqt, fname_pq, use_config_file):
    """Subset ARGO (db_type PHY or BGC) to QC-ed only data"""

    # Set up config dask cluster from config file
    client = Client(**cfgp.get_config_cluster_db_dict("ARGO-QC_" + db_type))
    if db_type == "BGC":
        print("Client dashboard address: ", client.dashboard_link)
        print(client.scheduler.address)

    paths = {"input_path": argo_path, "outdir_pq": outdir_pqt, "fname_pq": fname_pq}
    for key, value in paths.items():
        if value is None and not use_config_file:
            raise ValueError(f"{key} is required")
    paths["overwrite"] = db_type == "PHY"
    _cli.make_converter(
        ConverterArgoQC, "ARGO", db_type, use_config_file, **paths
    ).convert()

    client.shutdown()


def argo2argoqc_phy(argo_path, outdir_pqt, fname_pq, use_config_file):
    argo2argoqc("PHY", argo_path, outdir_pqt, fname_pq, use_config_file)


def parse_args(db_type, name):
    """Command line of argo2argoqc_<db_type>; name is the type in the help."""
    return _cli.parse_converter_args(
        f"{name} Argo parquet database",
        f"1002_{db_type}_ARGO-QC-DEV",
        {"-o": f"Destination path for best-quality {name} Argo parquet database"},
        description=f"Script to convert ARGO {db_type} database to QC-ed only data",
    )


# ------------------------------------------------------------------------------#
def main():
    args, use_config = parse_args("PHY", "physical")
    argo2argoqc_phy(args.i, args.o, args.f, use_config)


##########################################################################

if __name__ == "__main__":
    _cli.run(main, __file__)
