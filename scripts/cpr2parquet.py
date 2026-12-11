#!/usr/bin/env python3

## @file cpr2parquet.py
#
#
## @author David Nady <davidnady4yad@gmail.com>
#
# @date Fri 21 Mar 2025

##########################################################################
from crocolaketools.converter.converterCPR import ConverterCPR
from scripts import _cli

##########################################################################


def cpr2parquet(cpr_path, cpr_name, outdir_pqt_phy, outdir_pqt_bgc, fname_pq):
    """Convert CPR data to parquet format"""

    for db_type, outdir in (("PHY", outdir_pqt_phy), ("BGC", outdir_pqt_bgc)):
        converter = ConverterCPR(
            db="CPR",
            db_type=db_type,
            input_path=cpr_path,
            outdir_pq=outdir,
            outdir_schema="./schemas/CPR/",
            fname_pq=fname_pq,
            add_derived_vars=True,
        )
        converter.convert(cpr_name)
        del converter


# ------------------------------------------------------------------------------#
def main():
    required = {"required": True}
    args = _cli.parse_args(
        "Script to convert CPR csv file to parquet",
        {
            "-i": "Path to CPR csv file",
            "-n": "Name of CPR csv file",
            "--phy": "Destination path for physical-variables database",
            "--bgc": "Destination path for bgc-variables database",
            "-b": "Basename for output files",
        },
        {
            "-i": required,
            "-n": required,
            "--phy": required,
            "--bgc": required,
            "-b": "CPR",
        },
        config=False,
    )
    cpr2parquet(args.i, args.n, args.phy, args.bgc, args.b)


##########################################################################

if __name__ == "__main__":
    _cli.run(main, __file__)
