#!/usr/bin/env python3

## @file converterSaildrones.py
#
#  Converter for Saildrone NetCDF data to TRITON-compliant Parquet format
#
## @author David Nady <davidnady4yad@gmail.com>
##         Adapted from Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Sat 18 Apr 2025

##########################################################################
import dask
import pandas as pd
import xarray as xr
from crocolaketools import db_params
from crocolaketools.converter.converterNetCDF import ConverterNetCDF

##########################################################################

#: global attribute of the split pieces with the mission's first year
MISSION_START_ATTR = "crocolake_mission_start_year"


def mission_start_year(time):
    """Year of the first timestamp of the (decoded) time DataArray"""
    return pd.to_datetime(time.min().item()).year


class ConverterSaildrones(ConverterNetCDF):
    """class ConverterSaildrones: methods to generate parquet schemas for
    Saildrones NetCDF files

    The files can be split along row by setting split_size in datasets.yaml
    (default: not split); then convert them with split_and_convert.
    """

    DB = "Saildrones"
    OPEN_KWARGS = {"cache": False}
    SPLIT_DIM = "row"

    def __init__(self, config=None, db_type=None):
        super().__init__(config, db_type)
        # DOXY is provided in μmol/L and must become μmol/kg
        self.cols_to_convert = {"DOXY": "micromol/L2micromol/kg"}

    def processor(self):
        return self.process_df_chunked

    # ------------------------------------------------------------------------------#
    ## Read dataset into a pandas dataframe
    def dataset_to_df(self, ds):
        """Return the pandas dataframe of the variables of interest of ds, and
        the list of those variables"""

        invars = list(set(db_params.params["Saildrones"]) & set(ds.data_vars))
        df = pd.DataFrame({var: ds[var].values for var in invars})
        df["wmo_id"] = ds.attrs["wmo_id"]  # use wmo_id as a PLATFORM_NUMBER
        # a piece of a split file has the year of the whole file
        start = ds.attrs.get(MISSION_START_ATTR)
        start = mission_start_year(ds.time) if start is None else int(start)

        # CYCLE_NUMBER 0 starts in 2017, and 2020 was skipped (mission pause)
        df["CYCLE_NUMBER"] = start - 2017 + (start >= 2021)
        return df, invars

    def file_attrs(self, ds):
        """The mission's first year, which sets CYCLE_NUMBER"""
        time = xr.decode_cf(ds[["time"]])["time"].compute(scheduler="synchronous")
        return {MISSION_START_ATTR: mission_start_year(time)}

    # ------------------------------------------------------------------------------#
    ## Process large dataframe in chunks
    @dask.delayed(nout=1)
    def process_df_chunked(self, df, invars, rows_per_chunk=50000):
        """Process a large dataframe in chunks of rows_per_chunk rows to manage
        memory"""

        if len(df) <= rows_per_chunk:
            return self.process_df(df, invars)
        chunks = range(0, len(df), rows_per_chunk)
        return pd.concat(
            [self.process_df(df[i : i + rows_per_chunk], invars) for i in chunks],
            ignore_index=True,
        )

    # ------------------------------------------------------------------------------#
    ## Process pandas dataframe to standardize it to CrocoLake schema
    def process_df(self, df, invars):
        """Process pandas dataframe as generated from .nc file to standardize it
        to CrocoLake schema"""

        df = self.assign_depths(df)
        # Ensure all identifiers are non-null AFTER depth assignment
        df.dropna(subset=["time", "latitude", "longitude", "depth"], inplace=True)

        # Merge reads from multiple source (sensors) columns into a single
        # croco column
        df = self.merge_sources(df, db_params.params["Saildrones2CROCOLAKE"])

        df = self.standardize_data(df)

        bgc_cols = ["DOXY", "CHLA", "CDOM", "BBP700"]
        return self.remove_empty_rows(df, ["TEMP", "PSAL"], bgc_cols)

    # ------------------------------------------------------------------------------#
    ## Assign depths to variables
    def assign_depths(self, df):
        """Assign depths to variables based on known sensor installation depths"""

        depth_map = db_params.params["Saildrones_depth_map"]
        id_vars = ["time", "latitude", "longitude", "wmo_id", "CYCLE_NUMBER"]
        value_vars = [var for var in depth_map if var in df.columns]
        if not value_vars:
            return pd.DataFrame(columns=id_vars + ["depth"])

        df_long = df.melt(id_vars=id_vars, value_vars=value_vars).dropna(
            subset=["value"]
        )
        df_long["depth"] = df_long["variable"].map(depth_map)
        df_pivoted = df_long.pivot_table(
            index=id_vars + ["depth"], columns="variable", values="value"
        ).reset_index()
        df_pivoted.columns.name = None
        return df_pivoted

    def standardize_data(self, df):
        return self.standardize_from_depth(df, "latitude", ["TEMP", "PSAL", "PRES"])
