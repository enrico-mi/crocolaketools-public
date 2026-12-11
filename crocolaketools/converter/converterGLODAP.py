#!/usr/bin/env python3

## @file converterGLODAP.py
#
#
## @author Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Tue 04 Feb 2025

##########################################################################
import dask.dataframe as dd
import numpy as np
import pandas as pd
from crocolaketools import db_params
from crocolaketools.converter.converter import Converter

##########################################################################

CAST_COLS = ["expocode", "cruise", "station", "region", "cast"]


def cast_hash(df, cols):
    """Unique int64 hash of each sequence of values of columns cols"""
    concat = df[cols].astype(str).agg("-".join, axis=1)
    return pd.util.hash_pandas_object(concat, index=False).astype("int64")


class ConverterGLODAP(Converter):
    """class ConverterGLODAP: methods to generate parquet schemas for
    GLODAP database
    """

    DB = "GLODAP"
    DEFAULT_FILE = "GLODAPv3_Merged_Master_File.csv"

    # ------------------------------------------------------------------------------#
    ## Read file to convert into a pandas dataframe
    def read_to_df(self, filename=None, lock=None):
        """Read file (default: GLODAPv3_Merged_Master_File.csv) into a
        standardized dask dataframe"""

        ddf = self.read_csv(filename, dtype={"ph_scale": "string[pyarrow]"})
        # GLODAPv2 prefixes its columns with G2
        legacy = [c for c in ddf.columns if c.startswith("G2") and c[2:] not in ddf]
        return self.standardize_data(ddf.rename(columns={c: c[2:] for c in legacy}))

    # ------------------------------------------------------------------------------#
    ## Convert parquet schema to pandas
    def standardize_data(self, ddf):
        """Standardize dask dataframe to schema consistent across databases"""

        # convert GLODAP multiple time columns to one datetime
        datetime_cols = ["year", "month", "day", "hour", "minute"]
        ddf["JULD"] = dd.to_datetime(ddf[datetime_cols])
        ddf = ddf.drop(columns=datetime_cols)

        # GLODAP's quality control columns end with "f" (e.g. "nitratef")
        # and good values are 0 or 2
        qc_cols = [
            p
            for p in db_params.params["GLODAP2CROCOLAKE"]
            if p.endswith("f") and p in ddf.columns
        ]
        to_check = [p[:-1] for p in qc_cols] + ["temperature"]

        def keep_best_values(df):
            df = df.copy()
            for qc in qc_cols:
                bad = ~df[qc].isin([0, 2])
                df.loc[bad, qc] = pd.NA
                df.loc[bad, qc[:-1]] = pd.NA
            # temperature and pressure have no dedicated QC flag column of
            # their own, so bad values show up as GLODAP's -9999.0 sentinel
            # fill value instead; replace it with NA
            pres_temp = ["temperature", "pressure"]
            df[pres_temp] = df[pres_temp].replace(-9999.0, pd.NA)
            # remove rows without a valid pressure reading or with all NAs
            df = self.remove_all_NAs(df, ["pressure"])
            return self.remove_all_NAs(df, to_check)

        ddf = self.add_profile_id(ddf.map_partitions(keep_best_values).persist())
        ddf["date_update"] = np.datetime64("2026-07-28T04:55:00.000000000")
        return super().standardize_data(ddf)

    # ------------------------------------------------------------------------------#
    ## Add profile number
    def add_profile_id(self, ddf):
        """GLODAP has no profile number, so we create a temporary one,
        profile_nb, unique for each expocode given (cruise, station, region,
        cast). In GLODAP, cast number resets when any in ["expocode", "cruise",
        "station", "region"] changes: profiles of each expocode are numbered
        progressively from 1, ordering the sets of (cruise, station, region)
        by their hash and then by cast."""

        def order(casts):
            casts["hash_1"] = cast_hash(casts, CAST_COLS[:-1])
            return casts.sort_values(["expocode", "hash_1", "cast"])

        key = lambda df: cast_hash(df, CAST_COLS)
        ddf = self.add_profile_number(ddf, CAST_COLS, key, order, "expocode", "int64")
        return ddf.persist()
