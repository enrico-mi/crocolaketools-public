#!/usr/bin/env python3

## @file Converter.py
#
#
## original @author Enrico Milanese <enrico.milanese@whoi.edu>
#
## Adapted by Mahi Sarwar Anol <anol.mahi@gmail.com> (during incorporation of crocolakeloader into crocolaketools)
#
## @date Fri 04 Oct 2024

##########################################################################
import glob
import os
import warnings

import dask.dataframe as dd
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from crocolaketools import db_names, db_units

##########################################################################


def _pd_dtype(pa_type):
    """pandas dtype that a column of pyarrow type pa_type is cast to"""
    return "string[pyarrow]" if pa_type == pa.string() else pd.ArrowDtype(pa_type)


class Loader:
    """class Loader: methods to load different databases (generated with
    Converter) into one dataframe

    """

    def __init__(
        self,
        db_list=None,
        db_type=None,
        selected_variables=None,
        db_rootpath=None,
        qc_only=True,
    ):
        """Constructor

        Arguments:
        db_list            -- list of databases to consider
        db_type            -- type of database desired (PHY or BGC parameters)
        selected_variables -- list of columns to filter by
        db_rootpath            -- path to common root for all databases (this normally
                              should be None and left to the default set below)
        qc_only            -- if True, dictionary for only QC variables is used
                              (default is True)
        """

        # set list of databases to read
        db_list = db_names.databases if db_list is None else db_list
        self.db_list = [db_list] if isinstance(db_list, str) else db_list
        if not isinstance(db_list, (list, str)) or set(self.db_list) - set(
            db_names.databases
        ):
            raise ValueError(
                f"Database list db_list must be a list or a string, taking values in: {db_names.databases}"
            )
        print(f"Reading data from {self.db_list} .")

        self.db_type = "PHY" if db_type is None else db_type.upper()
        if self.db_type not in ["PHY", "BGC"]:
            raise ValueError("Database type db_type must be one of ['PHY', 'BGC']")
        print("Reading " + self.db_type + " parameters.")

        self.db_rootpath = "./" if db_rootpath is None else db_rootpath
        print("Looking for data in " + self.db_rootpath)

        self.filters = None
        self.__set_db_rootpaths()

        # build the global schema: the union of all the databases' columns (not
        # all of them are necessarily present in each database). Variables are
        # already checked for in params when the database is first created with
        # crocolaketools.converter.Converter
        self.__schemas = {
            db: pq.read_schema(self.db_paths[db] + "/_common_metadata")
            for db in self.db_list
        }
        fields = {}
        for db_schema in self.__schemas.values():
            for field in db_schema:
                fields.setdefault(field.name, field)
        metadata = self.__schemas[self.db_list[0]].metadata
        self.global_schema = pa.schema(fields.values(), metadata=metadata)
        admitted_vars = self.global_schema.names

        # check that selected variables are present in the database
        sel = selected_variables
        sel = admitted_vars if sel is None else [sel] if isinstance(sel, str) else sel
        if not isinstance(sel, list) or not sel or set(sel) - set(admitted_vars):
            raise ValueError(
                f"Selected variables must be a list of variables contained in the database: {admitted_vars}. Found {sel} instead."
            )
        self.selected_variables = sel

    # ------------------------------------------------------------------------------#
    ## Set list of databases to read
    def __set_db_rootpaths(self):
        """Find the path of each sub-database (Argo, GLODAP, etc.) to read
        from, and drop from db_list the databases that are not found: not all
        databases exist in both PHY and BGC db type
        """

        self.db_paths = {}
        for db in self.db_list:
            pattern = os.path.join(
                self.db_rootpath, "*" + db_names.databases_codenames[db] + "*"
            )
            paths = glob.glob(pattern)
            print(f"Searching for database {db} in {pattern}.\nFound {paths}")
            if len(paths) > 1:
                raise ValueError(f"Found multiple version of database {db}: {paths}.")
            if not paths or not os.path.exists(paths[0] + "/_common_metadata"):
                warnings.warn(
                    f"No database {db} found in {pattern}. It is possible that the database is present in another type (e.g. Spray Glider data exist in PHY but not in BGC type)."
                )
                continue
            self.db_paths[db] = paths[0]

        if not self.db_paths:
            raise ValueError(
                "No database found in the specified path. Please check the path and the database list."
            )
        self.db_list = list(self.db_paths)
        print(f"Reading databases from the following paths:\n{self.db_paths}")

    # ------------------------------------------------------------------------------#
    ## Read single database
    def __read_db_pq(self, db_name, target_schema):
        """Read parquet database applying all filters, adding the selected
        variables it lacks (filled with NAs, and its name for DB_NAME)

        Argument:
        db_name        --  database name
        target_schema  --  schema whose types the columns are cast to

        Returns:
        ddf  --  dask dataframe containing the filtered data
        """

        db_schema, cols = self.__schemas[db_name], self.selected_variables
        cols_to_read = [c for c in cols if c in db_schema.names]
        fill = {c: pd.NA for c in cols if c not in cols_to_read}
        fill.update({"DB_NAME": db_name} if "DB_NAME" in fill else {})
        dtypes = {c: _pd_dtype(target_schema.field(c).type) for c in cols}
        print(f"Reading columns {cols_to_read} from db {db_name}.")
        print(f"Adding empty columns {list(fill)} to db {db_name}")

        def read_db(local_path):
            ds = pq.ParquetDataset(local_path, schema=db_schema, filters=self.filters)
            df = ds.read(columns=cols_to_read).to_pandas()
            df = df.convert_dtypes(dtype_backend="pyarrow").assign(**fill)
            return df.astype(dtypes)[cols]

        return dd.from_map(read_db, glob.glob(self.db_paths[db_name] + "/*.parquet"))

    # ------------------------------------------------------------------------------#
    ## Set filters
    def set_filters(self, filters, reset_variables=False):
        """Store filters to later apply to dask.dataframe.read_parquet

        Argument:
        filters -- filters in the appropriate format for
                   dask.dataframe.read_parquet (see
        https://docs.dask.org/en/stable/generated/dask.dataframe.read_parquet.html)
        reset_variables -- if True, keep only the selected variables that the
                           filters operate on
        """

        def varnames(data):
            if isinstance(data, tuple):
                return [data[0]]
            if not isinstance(data, list):
                raise ValueError("Unsupported data type")
            return [name for item in data for name in varnames(item)]

        if filters is not None and reset_variables:
            names = varnames(filters)
            self.selected_variables = [v for v in self.selected_variables if v in names]
        self.filters = filters

    # ------------------------------------------------------------------------------#
    ## Get dataframes
    def get_dataframe(self, memory_check=False):
        """Return a dask dataframe containing all the relevant parameters from
        all the desired databases

        Argument:
        memory_check -- (optional) check memory usage and returns a computed
                        pandas dataframe if the usage is low

        Returns:
        ddf -- dask dataframe complete of all sub-databases; pandas dataframe if
               memory_check is performed and succesfull
        """

        ddf = dd.concat(
            [self.__read_db_pq(db, self.global_schema) for db in self.db_list]
        )
        if memory_check and ddf.memory_usage(deep=True).compute().sum() * 1e-6 < 256:
            print("Retrieved dataset smaller than 256 MB, returning it computed.")
            return ddf.compute()
        return ddf

    # ------------------------------------------------------------------------------#
    ## Add units for each field in the schema
    def add_units_to_schema(self):
        """Store each field's units (from db_units) in its metadata; QC and
        DATA_MODE fields have their own units, and fields like BBP470 take the
        units of the first reference name they contain (BBP)
        """

        reference = db_units.units["CROCOLAKE_UNITS"]

        def units(name):
            if "QC" in name or "DATA_MODE" in name:
                return reference["QC" if "QC" in name else "DATA_MODE"]
            key = next((k for k in reference if k in name), None)
            # fields with no reference name, such as DATE_UPDATE, have no units
            return reference.get(name if name in reference else key, "-")

        fields = [
            pa.field(f.name, f.type, metadata={"units": units(f.name)})
            for f in self.global_schema
        ]
        self.global_schema = pa.schema(fields)


##########################################################################
if __name__ == "__main__":
    Loader()
