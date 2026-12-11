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
from collections import defaultdict
from pathlib import Path
import dask
import dask.dataframe as dd
from dask.distributed import Lock
import pandas as pd
from crocolaketools import db_params
from crocolaketools.converter.converter import Converter

##########################################################################


class ConverterSaildrones(Converter):
    """class ConverterSaildrones: methods to generate parquet schemas for
    Saildrones NetCDF files"""

    DB = "Saildrones"

    def __init__(self, config=None, db_type=None):
        super().__init__(config, db_type)
        # DOXY is provided in μmol/L and must become μmol/kg
        self.cols_to_convert = {"DOXY": "micromol/L2micromol/kg"}

    # ------------------------------------------------------------------------------#
    ## Read netcdf files and convert them to dask dataframe
    def read_to_ddf(self, flist=None, lock=None):
        """Read list of netCDF files into a dask dataframe of processed data"""
        for fname in flist:
            if not fname.endswith(".nc"):
                raise ValueError(f"{fname} does not end with '.nc'.")
        return self.read_delayed(flist, lock, self.process_df_chunked)

    # ------------------------------------------------------------------------------#
    ## Read file to convert into a pandas dataframe
    @dask.delayed(nout=2)
    def read_to_df(self, filename=None, lock=None):
        """Read file (excluding relative path) into a pandas dataframe; returns
        the dataframe and the list of variables in it"""

        # Hold lock for the entire NetCDF operation to prevent race conditions
        with self.open_nc(filename, lock, engine="netcdf4", cache=False) as ds:
            invars = list(set(db_params.params["Saildrones"]) & set(ds.data_vars))
            df = pd.DataFrame({var: ds[var].values for var in invars})
            df["wmo_id"] = ds.attrs["wmo_id"]  # use wmo_id as a PLATFORM_NUMBER
            mission_start_year = pd.to_datetime(ds.time.min().item()).year

        # CYCLE_NUMBER 0 starts in 2017, and 2020 was skipped (mission pause)
        df["CYCLE_NUMBER"] = mission_start_year - 2017 + (mission_start_year >= 2021)
        return df, invars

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
        sensors = defaultdict(list)
        for sensor_var, croco_var in db_params.params["Saildrones2CROCOLAKE"].items():
            if sensor_var in df.columns:
                sensors[croco_var].append(sensor_var)
        for croco_var, existing in sensors.items():
            if len(existing) > 1:
                df[croco_var] = df[existing].bfill(axis=1).iloc[:, 0]
                df.drop(columns=[c for c in existing if c != croco_var], inplace=True)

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

    # ------------------------------------------------------------------------------#
    ## Convert file
    def convert(self, filenames=None, filepath=None):
        """Override convert to handle single file to compute delayed operations,
        and delegate to base class for multiple files.
        """

        if filenames is None:
            guess_path = Path(filepath or self.input_path)
            filenames = [p.name for p in guess_path.iterdir()]
        if isinstance(filenames, str):
            filenames = [filenames]
        if len(filenames) > 1:
            return super().convert(filenames=filenames, filepath=filepath)

        df, invars = self.read_to_df(filenames[0], Lock())
        df = self.process_df_chunked(df, invars).compute()
        ddf = dd.from_pandas(df, npartitions=1)
        self.call_guess_schema = True
        if self.add_derived_vars:
            ddf = self.compute_derived_variables(ddf)
        self.finalize_and_store(ddf, sort=False)
