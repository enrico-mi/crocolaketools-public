#!/usr/bin/env python3

## @file converterArgoQC.py
#
#
## @author Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Tue 04 Feb 2025

##########################################################################
import dask.dataframe as dd
import pandas as pd
import pyarrow.parquet as pq
from crocolaketools import db_names
from crocolaketools.converter.converter import Converter

##########################################################################

GOOD_QC = [1, 2, 5, 8]
#: columns kept for each parameter, with their dtype
KEPT_COLS = [("", "float32"), ("_QC", "uint8"), ("_ERROR", "float32")]


class ConverterArgoQC(Converter):
    """class ConverterArgoQC: methods to convert the Argo parquet database to
    its higher QC version
    """

    DB = "ARGO"

    def convert(self, filenames=None):

        if isinstance(filenames, list):
            ddf_c = dd.from_map(self.read_to_df, filenames)
        else:
            ddf_c = self.read_to_df(filename=filenames)
        if self.add_derived_vars:
            ddf_c = self.add_derived_variables(ddf_c)
        self.to_parquet(ddf_c.repartition(partition_size="300MB"))

    # ------------------------------------------------------------------------------#
    ## Read file to convert into a pandas dataframe
    def read_to_df(self, filename=None, lock=None):
        """Read ARGO parquet database (filename; default: input_path) into a
        dask dataframe and update its columns to match the format for higher
        QC data; lock is unused, for compatibility with Converter"""

        ddf = self.update_cols(self.read_pq(filename=filename))
        self.generate_schema(ddf.columns.to_list())
        return ddf

    # ------------------------------------------------------------------------------#
    ## Read ARGO parquet database
    def read_pq(self, filename=None):
        """Generate filters and basenames, and read in the ARGO database"""

        filters, self.param_basenames = self.generate_qc_schema_filters()
        filename = self.input_path if filename is None else filename
        print("Reading ARGO database from ", filename)
        ddf = dd.read_parquet(
            filename,
            engine="pyarrow",
            dtype_backend="pyarrow",
            filters=filters,
            split_row_groups=False,
        )
        cols_cat = [param for param in ddf.columns if "DATA_MODE" in param]
        return ddf.categorize(columns=cols_cat + ["DIRECTION"])

    # ------------------------------------------------------------------------------#
    ## Update columns
    def update_cols(self, ddf):
        """Update columns to keep the best values for each row, add database
        name, and remove extra columns"""

        ddf = ddf.map_partitions(
            self.keep_best_values, self.param_basenames, self.db_type
        )
        sfx = ["_ADJUSTED", "_ADJUSTED_QC", "_ADJUSTED_ERROR"]
        adjusted = [p + x for p in self.param_basenames for x in sfx]
        ddf = ddf.drop(columns=[c for c in adjusted if c in ddf.columns])
        ddf = ddf.map_partitions(self.keep_pos_juld_best_values, self.param_basenames)
        ddf = ddf.map_partitions(self.remove_all_NAs, self.param_basenames)

        def categorical(categories):
            categories = pd.Series(categories, dtype="string[pyarrow]")
            return pd.CategoricalDtype(categories=categories, ordered=False)

        if "DB_NAME" not in ddf.columns:
            ddf["DB_NAME"] = self.db
            ddf["DB_NAME"] = ddf["DB_NAME"].astype(categorical(db_names.databases))
        data_mode_columns = [col for col in ddf.columns if "DATA_MODE" in col]
        ddf[data_mode_columns] = ddf[data_mode_columns].astype(
            categorical(["R", "A", "D"])
        )
        return ddf

    # ------------------------------------------------------------------------------#
    ## Keep best values for each row
    def keep_best_values(self, df, param_basenames, db_type):
        """Keep the best observation available for each row

        Arguments:
        df    --  a row of a pandas dataframe containing Argo observations
        param_basename -- base name of the parameters to keep (i.e. <PARAM> in Argo
                          convention)
        db_type -- database type, either "PHY" or "BGC"; PHY has one DATA_MODE
                   variable for all variables of each row, BGC has one
                   DATA_MODE variable for each variable of each row

        Returns:
        df  --  updated dataframe
        """

        df = df.copy()
        for param in param_basenames:
            dm = df[param + "_DATA_MODE" if db_type == "BGC" else "DATA_MODE"]
            adj = param + "_ADJUSTED"
            adjusted = df[adj].notna() & df[adj + "_QC"].isin(GOOD_QC)
            adjusted &= dm.isin(["A", "D"])
            # core variables in real time come with param set to param (not
            # param+"_ADJUSTED")
            core = param in ["PRES", "TEMP", "PSAL"]
            realtime = core & df[param].notna() & df[param + "_QC"].isin(GOOD_QC)
            realtime &= dm == "R"

            # Keep best values reducing the number of columns, NA otherwise
            for sfx, dtype in KEPT_COLS:
                col = param + sfx
                df.loc[adjusted, col] = df.loc[adjusted, adj + sfx]
                no_value = ~(adjusted | realtime) | (realtime & (sfx == "_ERROR"))
                df.loc[no_value, col] = pd.NA
                if df[col].dtypes != dtype + "[pyarrow]":
                    df[col] = df[col].astype(dtype + "[pyarrow]")
        return df

    # ------------------------------------------------------------------------------#
    ## Keep only rows with good POSITION_QC and JULD_QC
    def keep_pos_juld_best_values(self, df, cols_used):
        """Discard observations if we don't have a good position and time: fill
        cols_used with NA (rows with all NAs will be removed later)"""

        df = df.copy()
        good = df["POSITION_QC"].isin(GOOD_QC) & df["JULD_QC"].isin(GOOD_QC)
        df.loc[~good, cols_used] = pd.NA
        return df

    # ------------------------------------------------------------------------------#
    ## Generate schema and filters for ARGO QC
    def generate_qc_schema_filters(self):
        """Generate schema and filters for ARGO QC from ARGO standard names

        Returns:
        filterQC -- list of tuples to filter by QC and data mode
        param_basenames -- list of base names of parameters (i.e. <PARAM> in Argo)
        """

        filters = []
        param_basenames = []
        for param in pq.read_schema(self.input_path / "_common_metadata").names:
            if "_QC" not in param or "POSITION" in param:
                continue
            adjusted = "_ADJUSTED_QC" in param
            base = param.removesuffix("_ADJUSTED_QC" if adjusted else "_QC")
            if base == "JULD":
                continue
            if base not in param_basenames:
                param_basenames.append(base)
            filter_loc = [(param, "in", [1, 2])]
            if self.db_type == "BGC":
                mode = ("in", ["A", "D"]) if adjusted else ("==", "R")
                filter_loc.append((base + "_DATA_MODE", *mode))
            filters.append(filter_loc)
        return filters, param_basenames
