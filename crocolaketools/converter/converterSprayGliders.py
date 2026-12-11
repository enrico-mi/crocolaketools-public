#!/usr/bin/env python3

## @file converterSprayGliders.py
#
#
## @author Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Tue 04 Feb 2025

##########################################################################
import dask
import pandas as pd
from crocolaketools import db_params
from crocolaketools.converter.converterNetCDF import ConverterNetCDF, repair_str_attrs

##########################################################################

#: Profiles per netCDF chunk when datasets.yaml does not say.
DEFAULT_CHUNK_PROFILE = 5000

__all__ = ["ConverterSprayGliders", "DEFAULT_CHUNK_PROFILE", "repair_str_attrs"]


class ConverterSprayGliders(ConverterNetCDF):
    """class ConverterSprayGliders: methods to generate parquet schemas for
    Spray Gliders netCDF files

    The files are large: they are split along profile into pieces of
    chunk_profile profiles (datasets.yaml) with prepare_data, or with
    split_and_convert that also converts the pieces and removes them.
    """

    DB = "SprayGliders"
    ENGINE = "h5netcdf"
    SPLIT_DIM = "profile"
    SPLIT_SIZE_KEY = "chunk_profile"
    DEFAULT_SPLIT_SIZE = DEFAULT_CHUNK_PROFILE

    @property
    def chunk_profile(self):
        """Profiles per piece (the split size)"""
        return self.split_size

    @chunk_profile.setter
    def chunk_profile(self, value):
        self.split_size = value

    # ------------------------------------------------------------------------------#
    ## Split large netcdf files
    def prepare_data(self, flist=None, lock=None, chunk_profile=None):
        """Split each netCDF file in flist (default: all in input_path) into
        pieces of chunk_profile profiles (default: chunk_profile in
        datasets.yaml, else 5000) saved in tmp_path"""
        super().prepare_data(flist, lock, chunk_profile)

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
        invars.append("date_update")
        return df, invars

    # ------------------------------------------------------------------------------#
    ## Process pandas dataframe to standardize it to CrocoLake schema
    @dask.delayed(nout=1)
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
