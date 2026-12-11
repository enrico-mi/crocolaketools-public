#!/usr/bin/env python3

## @file converterSprayGliders.py
#
#
## @author Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Tue 04 Feb 2025

##########################################################################
import pandas as pd
from crocolaketools import db_params
from crocolaketools.converter.converterNetCDF import ConverterNetCDF

##########################################################################


class ConverterSprayGliders(ConverterNetCDF):
    """class ConverterSprayGliders: methods to generate parquet schemas for
    Spray Gliders netCDF files

    The files are large: they are split along profile into pieces of
    chunk_profile profiles (datasets.yaml, default 5000).
    """

    DB = "SprayGliders"
    ENGINE = "h5netcdf"
    SPLIT_DIM = "profile"
    SPLIT_SIZE_KEY = "chunk_profile"
    DEFAULT_SPLIT_SIZE = 5000

    # ------------------------------------------------------------------------------#
    ## Read dataset into a pandas dataframe
    def dataset_to_df(self, ds):
        """Return the pandas dataframe of the variables of interest of ds, and
        the list of those variables"""

        # product 4.0 files use latitude/longitude
        renames = {"latitude": "lat", "longitude": "lon"}
        ds = ds.rename_vars({k: v for k, v in renames.items() if k in ds})
        if "mission" in ds.variables:
            # 'mission' holds indices into 'mission_name'
            ds["mission"] = ds["mission_name"].isel(trajectory=ds["mission"])
        elif "mission_name_profile" in ds.variables:
            # product 4.0 files store the mission name of each profile
            ds["mission"] = ds["mission_name_profile"]
        else:
            raise KeyError("Neither 'mission' nor 'mission_name_profile' found.")
        # old files store mission names as bytes, new files as str
        if ds["mission"].dtype.kind == "S":
            ds["mission"] = ds["mission"].str.decode("utf-8")
        ds = ds.drop_vars(["mission_name"], errors="ignore")
        invars = list(set(db_params.params["SprayGliders"]) & set(ds.variables))
        df = ds[invars].to_dataframe()
        date_created = pd.to_datetime(ds.attrs["date_created"], utc=True)
        df["date_update"] = date_created.tz_localize(None)
        # process_df keeps only the columns in invars
        invars.append("date_update")
        return df, invars

    # ------------------------------------------------------------------------------#
    ## Process pandas dataframe to standardize it to CrocoLake schema
    def process_df(self, df, invars):
        """Process pandas dataframe as generated from .nc file, with variables
        invars, to standardize it to CrocoLake schema"""

        # deal with different variable names in different files
        df = df.reset_index(drop=False).rename(
            columns={"temp": "temperature", "sal": "salinity"}
        )
        invars = invars + ["temperature", "salinity"]
        df = df.drop(columns=[c for c in df.columns if c not in invars])
        df = self.standardize_data(df)

        return self.remove_empty_rows(df, ["TEMP", "PSAL"], ["CHLA", "DOXY"])

    def standardize_data(self, df):
        return self.standardize_from_depth(df, "lat", ["TEMP", "PSAL", "PRES"])
