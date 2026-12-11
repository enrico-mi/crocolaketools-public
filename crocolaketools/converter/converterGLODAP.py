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
from crocolaketools.converter.converterCSV import ConverterCSV

##########################################################################

CAST_COLS = ["expocode", "cruise", "station", "region", "cast"]


def cast_hash(df, cols):
    """Unique int64 hash of each sequence of values of columns cols"""
    concat = df[cols].astype(str).agg("-".join, axis=1)
    return pd.util.hash_pandas_object(concat, index=False).astype("int64")


class ConverterGLODAP(ConverterCSV):
    """class ConverterGLODAP: methods to generate parquet schemas for
    GLODAP database
    """

    DB = "GLODAP"
    DEFAULT_FILE = "GLODAPv3_Merged_Master_File.csv"
    CSV_KWARGS = {"dtype": {"ph_scale": "string[pyarrow]"}}

    # ------------------------------------------------------------------------------#
    ## Rename legacy columns
    def prepare_csv(self, ddf):
        """GLODAPv2 prefixes its columns with G2: remove the prefix"""
        legacy = [c for c in ddf.columns if c.startswith("G2") and c[2:] not in ddf]
        return ddf.rename(columns={c: c[2:] for c in legacy})

    # ------------------------------------------------------------------------------#
    ## Convert parquet schema to pandas
    def standardize_data(self, ddf):
        """Standardize dask dataframe to schema consistent across databases"""

        # convert GLODAP multiple time columns to one datetime
        datetime_cols = ["year", "month", "day", "hour", "minute"]
        ddf["JULD"] = dd.to_datetime(ddf[datetime_cols])
        ddf = ddf.drop(columns=datetime_cols)

        # GLODAP's quality control columns end with "f" (e.g. "nitratef")
        flags = {
            param: param[:-1]
            for param in db_params.params["GLODAP2CROCOLAKE"]
            if param.endswith("f") and param in ddf.columns
        }
        # persisted, as add_profile_id computes the unique profiles; they are
        # numbered after removing the bad rows, so the numbers have no gaps
        ddf = ddf.map_partitions(self.keep_best_values, flags).persist()
        ddf = self.add_profile_id(ddf)

        ddf["date_update"] = np.datetime64("2026-07-28T04:55:00.000000000")
        return super().standardize_data(ddf)

    # ------------------------------------------------------------------------------#
    ## Keep values with good QC flags
    def keep_best_values(self, df, flags):
        """Set to NA the values of pandas dataframe df whose QC flag (flags:
        {QC flag column: value column}) is not 0 or 2, and the fill values of
        temperature and pressure; remove the rows without pressure or without
        any of the checked values"""

        df = self.mask_bad_values(df, flags, [0, 2])
        # temperature and pressure have no dedicated QC flag column of their
        # own, so bad values show up as GLODAP's -9999.0 sentinel fill value
        # instead; replace it with NA
        pres_temp = ["temperature", "pressure"]
        df[pres_temp] = df[pres_temp].replace(-9999.0, pd.NA)
        df = self.remove_empty_rows(df, ["pressure"])
        return self.remove_empty_rows(df, list(flags.values()) + ["temperature"])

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
        # key is computed row by row: persist to compute it only once
        return ddf.persist()
