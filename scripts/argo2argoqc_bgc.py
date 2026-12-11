#!/usr/bin/env python3

## @file argo2argoqc_bgc.py
#
# Subset the Argo BGC parquet database to QC-ed only data; see
# argo2argoqc_phy.py.
#
## @author Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Wed 30 Oct 2024

##########################################################################
from scripts import _cli
from scripts.argo2argoqc_phy import argo2argoqc, parse_args

##########################################################################


def argo2argoqc_bgc(argo_bgc_path, outdir_bgc_pqt, fname_pq, use_config_file):
    argo2argoqc("BGC", argo_bgc_path, outdir_bgc_pqt, fname_pq, use_config_file)


# ------------------------------------------------------------------------------#
def main():
    args, use_config = parse_args("BGC", "bgc")
    argo2argoqc_bgc(args.i, args.o, args.f, use_config)


##########################################################################

if __name__ == "__main__":
    _cli.run(main, __file__)
