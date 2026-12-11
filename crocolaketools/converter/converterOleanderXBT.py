#!/usr/bin/env python3

## @file converterOleanderXBT.py
#
#
## @author David Nady <davidnady4yad@gmail.com>
##         Adapted from Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Wed 16 Jul 2025

##########################################################################
import dask
import pandas as pd
from crocolaketools import db_params
from crocolaketools.converter.converter import Converter

##########################################################################


class ConverterOleanderXBT(Converter):
    """class ConverterOleanderXBT: methods to generate parquet schemas for
    OleanderXBT netCDF files
    """

    DB = "OleanderXBT"

    # ------------------------------------------------------------------------------#
    ## Read netcdf files and convert them to dask dataframe
    def read_to_ddf(self, flist=None, lock=None):
        """Read list of netCDF files into a dask dataframe of processed data"""
        return self.read_delayed(flist, lock, self.process_df)

    # ------------------------------------------------------------------------------#
    ## Read file to convert into a pandas dataframe
    @dask.delayed(nout=2)
    def read_to_df(self, filename=None, lock=None):
        """Read file (excluding relative path) into a pandas dataframe; returns
        the dataframe and the list of variables in it"""

        with self.open_nc(filename, lock, engine="netcdf4") as ds:
            invars = list(set(db_params.params["OleanderXBT"]) & set(ds.variables))
            df = ds[invars].to_dataframe()
            df["date_update"] = pd.to_datetime(ds.attrs["date_created"])
        return df, invars

    # ------------------------------------------------------------------------------#
    ## Process pandas dataframe to standardize it to CrocoLake schema
    @dask.delayed(nout=1)
    def process_df(self, df, invars):
        """Standardize dataframe to CrocoLake schema and remove rows without
        temperature"""

        df = self.standardize_data(df.reset_index(drop=False))
        return self.remove_all_NAs(df, ["TEMP"])

    def standardize_data(self, df):
        return self.standardize_from_depth(df, "latitude", ["TEMP", "PRES"])
