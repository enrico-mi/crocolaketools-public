#!/usr/bin/env python3

## @file converterOleanderXBT.py
#
#
## @author David Nady <davidnady4yad@gmail.com>
##         Adapted from Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Wed 16 Jul 2025

##########################################################################
import pandas as pd
from crocolaketools import db_params
from crocolaketools.converter.converterNetCDF import ConverterNetCDF

##########################################################################


class ConverterOleanderXBT(ConverterNetCDF):
    """class ConverterOleanderXBT: methods to generate parquet schemas for
    OleanderXBT netCDF files

    The files are split along profile when split_size is set in datasets.yaml
    (default: not split).
    """

    DB = "OleanderXBT"
    SPLIT_DIM = "profile"

    # ------------------------------------------------------------------------------#
    ## Read dataset into a pandas dataframe
    def dataset_to_df(self, ds):
        """Return the pandas dataframe of the variables of interest of ds, and
        the list of those variables"""

        invars = list(set(db_params.params["OleanderXBT"]) & set(ds.variables))
        df = ds[invars].to_dataframe()
        date_created = pd.to_datetime(ds.attrs["date_created"], utc=True)
        df["date_update"] = date_created.tz_localize(None)
        return df, invars

    # ------------------------------------------------------------------------------#
    ## Process pandas dataframe to standardize it to CrocoLake schema
    def process_df(self, df, invars):
        """Standardize dataframe to CrocoLake schema and remove rows without
        temperature"""

        df = self.standardize_data(df.reset_index(drop=False))
        return self.remove_empty_rows(df, ["TEMP"])

    def standardize_data(self, df):
        return self.standardize_from_depth(df, "latitude", ["TEMP", "PRES"])
