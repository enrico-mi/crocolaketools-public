import numpy as np
import pandas as pd
from crocolaketools import db_params
from crocolaketools.converter.converter import Converter

#######################################################################################################

PROFILE_COLS = ["TimeSeriesSite", "CRUISE", "STNNBR", "CASTNO"]


class ConverterSPOTS(Converter):
    """class ConverterSPOTS: methods to generate parquet schemas for SPOTS database"""

    DB = "SPOTS"
    DEFAULT_FILE = "spots.csv"

    # -------------------------------------------------------------------------------------------------------------#
    ## Read file to convert into a pandas dataframe
    def read_to_df(self, filename=None, lock=None):
        """Read file (default: spots.csv) into a standardized dask dataframe"""
        return self.standardize_data(self.read_csv(filename))

    # -------------------------------------------------------------------------------------------------------------#
    ## Convert parquet schema to pandas
    def standardize_data(self, ddf):
        """Standardize dask dataframe to schema consistent across databases"""

        ddf = self.add_profile_id(ddf)
        # convert SPOTS date and time columns to one datetime, with time as
        # midnight for rows missing a time
        ddf["TIME"] = ddf["TIME"].fillna(0)
        ddf = ddf.map_partitions(self.add_datetime).persist()

        # keep only good QC values: SPOTS' quality control columns end with
        # "_FLAG_W" (e.g. "NITRAT_FLAG_W") and 2 means usable
        params_to_check = []
        for param in db_params.params["SPOTS2CROCOLAKE"]:
            if param.endswith("_FLAG_W") and param in ddf.columns:
                ddf = ddf.map_partitions(self.keep_best_values, param)
                params_to_check.append(param[:-7])

        # Use bottle salinity when available, otherwise use CTD salinity
        use_salnty = ~ddf["SALNTY"].isna()
        ddf["PSAL"] = ddf["SALNTY"].fillna(ddf["CTDSAL"])
        ctd_flag = ddf["CTDSAL_FLAG_W"] if "CTDSAL_FLAG_W" in ddf.columns else pd.NA
        ddf["PSAL_QC"] = ddf["SALNTY_FLAG_W"].where(use_salnty, ctd_flag)
        ddf = ddf.map_partitions(self.add_error_column, "SALNTY", "PSAL")

        ddf = ddf.map_partitions(self.remove_all_NAs, params_to_check + ["PSAL"])
        ddf = ddf.persist()
        ddf["date_update"] = np.datetime64("2024-02-22T00:00:00.00000000")
        for value_name in ["OXYGEN", "NITRAT", "PHSPHT", "SILCAT", "ALKALI", "PH_TOT"]:
            ddf = ddf.map_partitions(self.add_error_column, value_name)

        # Replace SPOTS fill values with missing values
        ddf = ddf.map_partitions(lambda df: df.mask(df.eq(-999), np.nan))
        return super().standardize_data(ddf)

    # -------------------------------------------------------------------------------------------------------------#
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

    # -------------------------------------------------------------------------------------------------------------#
    ## Add profile ID
    def add_profile_id(self, ddf):
        """Create deterministic profile identifiers from SPOTS cast metadata."""

        missing = [column for column in PROFILE_COLS if column not in ddf.columns]
        if missing:
            raise ValueError(
                "SPOTS input must contain profile-identifying columns: "
                + ", ".join(missing)
            )

        def profile_key(df):
            return df[PROFILE_COLS].fillna("").astype("string").agg("|".join, axis=1)

        order = lambda rows: rows.sort_values(PROFILE_COLS)
        return self.add_profile_number(
            ddf, PROFILE_COLS, profile_key, order, "TimeSeriesSite", "int32"
        )

    # -------------------------------------------------------------------------------------------------------------#
    ## Keep best values for each row
    def keep_best_values(self, df, param):
        """Set to NA the values of the parameter and its qc variable param where
        param is not 2"""

        df = df.copy()
        condition = ~df[param].isin([2])
        df.loc[condition, param] = pd.NA
        df.loc[condition, param[:-7]] = pd.NA
        return df

    # -------------------------------------------------------------------------------------------------------------#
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
