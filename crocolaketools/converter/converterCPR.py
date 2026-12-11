#!/usr/bin/env python3

## @file converterCPR.py
#
#
## @author David Nady <davidnady4yad@gmail.com>
#
# @date Fri 21 Mar 2025

##########################################################################
import warnings
import pandas as pd
from crocolaketools import db_params
from crocolaketools.converter.converter import Converter

##########################################################################


class ConverterCPR(Converter):
    """class ConverterCPR: methods to generate parquet schemas for
    Continuous Plankton Recorder (CPR) database
    """

    DB = "CPR"

    def __init__(self, db=None, db_type=None, **config):
        """Constructor; config takes the keys of Converter's config
        (input_path, outdir_pq, outdir_schema, fname_pq, add_derived_vars,
        overwrite, tmp_path)"""
        Converter.__init__(self, dict(config, db=db, db_type=db_type))

    def read_to_df(self, filename=None, lock=None):
        """Read file (including relative path) into a standardized pandas
        dataframe"""

        if filename is None:
            raise ValueError("No filename provided for CPR database.")
        input_fname = self.input_path / filename
        print(f"Reading CPR file: {input_fname}")
        return self.standardize_data(pd.read_csv(input_fname, low_memory=False))

    def standardize_data(self, df):
        """Standardize pandas dataframe to schema consistent across databases"""

        df = df.rename(columns=db_params.params["CPR2CROCOLAKE"])
        datetime_cols = ["Year", "Month", "Day", "Hour"]
        if "JULD" in df.columns:
            df["JULD"] = pd.to_datetime(df["JULD"])
        elif all(col in df.columns for col in datetime_cols):
            df["JULD"] = pd.to_datetime(df[datetime_cols])
        else:
            warnings.warn("No valid date columns found. Unable to construct 'JULD'.")

        # Ensure data types match the Crocolake schema
        dtypes = dict(LATITUDE="float32", LONGITUDE="float32", PLATFORM_NUMBER="string")
        df = df.astype({c: t for c, t in dtypes.items() if c in df.columns})
        return super().standardize_data(df)
