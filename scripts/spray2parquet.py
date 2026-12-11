#!/usr/bin/env python3

## @file spray2parquet.py
#
#
## @author Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Wed 30 Oct 2024

##########################################################################
from dask.distributed import Client, Lock

from crocolaketools.config import config_paths as cfgp
from crocolaketools.converter.converterSprayGliders import ConverterSprayGliders
from scripts import _cli
from scripts._cli import print

##########################################################################


def _convert_db_type(
    db_type, client, spray_path, outdir_pqt, fname_pq, use_config_file
):
    """Convert one database type (PHY or BGC). Returns the active client."""

    paths = {"input_path": spray_path, "outdir_pq": outdir_pqt}
    paths.update(fname_pq=fname_pq, tmp_path="./tmp_spray/")
    converter = _cli.make_converter(
        ConverterSprayGliders, "SprayGliders", db_type, use_config_file, **paths
    )

    # on failure, remove tmp_path only if this run created it
    tmp_existed = converter.tmp_path.exists()
    try:
        print("Creating temporary files...")
        converter.prepare_data(lock=Lock())
        print("Temporary files created.")

        # Restarting the server forces dask to free the memory
        client.shutdown()
        client = Client(**cfgp.get_config_cluster_db_dict("SPRAY_GLIDERS"))

        print("Converting temporary files to parquet...")
        converter.convert(filepath=converter.tmp_path)
    except BaseException as e:
        # FileExistsError: another run created tmp_path meanwhile
        created_here = not tmp_existed and not isinstance(e, FileExistsError)
        if created_here and converter.tmp_path.exists():
            print(f"{db_type} conversion failed, removing temporary files...")
            # keep the original exception
            try:
                converter.cleanup()
            except Exception as cleanup_error:
                print(
                    f"Warning: could not remove temporary path "
                    f"{converter.tmp_path}: {cleanup_error}. Remove it by "
                    "hand before the next run."
                )
        raise

    print("Temporary files converted to parquet.")
    print(db_type + " files converted to parquet.")
    print("Removing temporary files...")
    converter.cleanup()
    del converter
    print("done.")

    return client


def spray2parquet(
    spray_path=None, outdir_pqt=None, fname_pq=None, use_config_file=None, db_type=None
):
    """Convert Spray Gliders to parquet.

    db_type  --  "PHY" or "BGC" to convert only that type; None converts PHY,
                 then BGC
    """

    for dbt in ["PHY", "BGC"] if db_type is None else [db_type.upper()]:
        print("Working on " + dbt + " files...")
        # A new client per type forces dask to free the memory
        client = Client(**cfgp.get_config_cluster_db_dict("SPRAY_GLIDERS"))
        client = _convert_db_type(
            dbt, client, spray_path, outdir_pqt, fname_pq, use_config_file
        )
        client.shutdown()


# ------------------------------------------------------------------------------#
def main():
    args, use_config = _cli.parse_converter_args(
        "Spray Gliders data",
        "1200_PHY_SPRAY-DEV.parquet",
        {"-d --db-type": "Convert only this type (PHY or BGC); default: PHY, then BGC"},
        {"-d --db-type": {"type": str.upper, "choices": ["PHY", "BGC"]}},
    )
    spray2parquet(args.i, args.o, args.f, use_config, args.db_type)


##########################################################################
if __name__ == "__main__":
    _cli.run(main, __file__)
