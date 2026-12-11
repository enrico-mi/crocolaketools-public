import numpy as np
import pandas as pd
from crocolaketools import db_params
from crocolaketools.converter.converterCSV import ConverterCSV

##########################################################################

PROFILE_COLS = ["TimeSeriesSite", "CRUISE", "STNNBR", "CASTNO"]


class ConverterSPOTS(ConverterCSV):
    """class ConverterSPOTS: methods to generate parquet schemas for SPOTS database"""

    DB = "SPOTS"
    DEFAULT_FILE = "spots.csv"

    # ------------------------------------------------------------------------------#
    ## Convert parquet schema to pandas
    def standardize_data(self, ddf):
        """Standardize dask dataframe to schema consistent across databases"""

        # convert SPOTS date and time columns to one datetime, with time as
        # midnight for rows missing a time
        ddf["TIME"] = ddf["TIME"].fillna(0)
        ddf = ddf.map_partitions(self.add_datetime)

        # SPOTS' quality control columns end with "_FLAG_W" (e.g.
        # "NITRAT_FLAG_W")
        flags = {
            param: param[:-7]
            for param in db_params.params["SPOTS2CROCOLAKE"]
            if param.endswith("_FLAG_W") and param in ddf.columns
        }
        # persisted, as add_profile_id computes the unique profiles; they are
        # numbered before removing the bad rows, so the numbers may have gaps
        ddf = self.add_profile_id(ddf.persist())
        ddf = ddf.map_partitions(self.keep_best_values, flags)

        for value_name in ["OXYGEN", "NITRAT", "PHSPHT", "SILCAT", "ALKALI", "PH_TOT"]:
            ddf = ddf.map_partitions(self.add_error_column, value_name)
        # Replace SPOTS fill values with missing values
        ddf = ddf.map_partitions(lambda df: df.mask(df.eq(-999), np.nan))

        ddf["date_update"] = np.datetime64("2024-02-22T00:00:00.000000000")
        return super().standardize_data(ddf)

    # ------------------------------------------------------------------------------#
    ## Keep values with good QC flags
    def keep_best_values(self, df, flags):
        """Set to NA the values of pandas dataframe df whose QC flag (flags:
        {QC flag column: value column}) is not 2, merge bottle and CTD
        salinity into PSAL, and remove the rows without any of the checked
        values"""

        df = self.mask_bad_values(df, flags, [2])
        # Use bottle salinity when available, otherwise use CTD salinity
        use_salnty = df["SALNTY"].notna()
        df["PSAL"] = df["SALNTY"].fillna(df["CTDSAL"])
        ctd_flag = df["CTDSAL_FLAG_W"] if "CTDSAL_FLAG_W" in df.columns else pd.NA
        df["PSAL_QC"] = df["SALNTY_FLAG_W"].where(use_salnty, ctd_flag)
        df = self.add_error_column(df, "SALNTY", "PSAL")
        return self.remove_empty_rows(df, list(flags.values()) + ["PSAL"])

    # ------------------------------------------------------------------------------#
    ## Add datetime
    def add_datetime(self, df):
        """Add a single datetime column from SPOTS date and time columns."""

        df = df.copy()
        date_str = df["DATE"].astype("Int64").astype(str)
        time_str = df["TIME"].astype("Int64").astype(str).str.zfill(4)
        df["JULD"] = pd.to_datetime(
            date_str + time_str, format="%Y%m%d%H%M", errors="coerce"
        )
        return df

    # ------------------------------------------------------------------------------#
    ## Add profile ID
    def add_profile_id(self, ddf):
        """Create deterministic profile identifiers from SPOTS cast metadata."""

        def profile_key(df):
            return df[PROFILE_COLS].fillna("").astype("string").agg("|".join, axis=1)

        order = lambda rows: rows.sort_values(PROFILE_COLS)
        ddf = self.add_profile_number(
            ddf, PROFILE_COLS, profile_key, order, "TimeSeriesSite", "int32"
        )
        # profile_key is computed row by row: persist to compute it only once
        return ddf.persist()

    # ------------------------------------------------------------------------------#
    ## Add error column
    def add_error_column(self, df, value_name, error_name=None):
        """Add error column <error_name>_ERROR to pandas dataframe, from the
        accuracy (<value_name>_A) if available, otherwise from the precision
        (<value_name>_P); error_name handles cases where the source parameter
        is renamed before output, e.g., SALNTY_P/SALNTY_A to create PSAL_ERROR
        """

        error_col = (error_name or value_name) + "_ERROR"
        precision_col, accuracy_col = value_name + "_P", value_name + "_A"
        df[error_col] = pd.NA
        has_p, has_a = df[precision_col].notna(), df[accuracy_col].notna()
        df.loc[has_p & ~has_a, error_col] = df.loc[has_p & ~has_a, precision_col]
        df.loc[has_a, error_col] = df.loc[has_a, accuracy_col]
        return df
