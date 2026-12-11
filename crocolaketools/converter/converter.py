#!/usr/bin/env python3

## @file converter.py
#
#
## @author Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Fri 04 Oct 2024

##########################################################################
import logging
import warnings
from collections import defaultdict
from contextlib import contextmanager
from pathlib import Path

import dask
import dask.dataframe as dd
import gsw
import pandas as pd
import pyarrow as pa
import xarray as xr
from dask.distributed import Lock

from crocolaketools import db_names, db_params
from crocolaketools.config import config_paths as cfgp
from crocolaketools.converter import units_conversion

logging.getLogger("distributed.shuffle._scheduler_plugin").setLevel(logging.ERROR)
##########################################################################

DERIVED_VARS = ["ABS_SAL_COMPUTED", "CONSERVATIVE_TEMP_COMPUTED", "SIGMA1_COMPUTED"]
NO_SCHEMA_WARNING = (
    "No schema found. You might encounter issues when storing to parquet."
)
#: to_parquet arguments shared by all converters
PARQUET_KW = dict(engine="pyarrow", write_metadata_file=True, write_index=False)
NO_LOCK_WARNING = (
    "No lock provided. This might lead to concurrency or segmentation fault errors."
)


#: seconds to wait for a lock before giving up on a file
LOCK_TIMEOUT = 600


def warn_if_no_lock(lock):
    if lock is None:
        warnings.warn(NO_LOCK_WARNING)


@contextmanager
def hold_lock(lock, filename):
    """Hold lock (if any) while working on filename; raise TimeoutError if the
    lock is not acquired within LOCK_TIMEOUT seconds, as filename would be
    skipped"""
    if lock is None:
        yield
        return
    if not lock.acquire(timeout=LOCK_TIMEOUT):
        raise TimeoutError(
            f"Lock not acquired within {LOCK_TIMEOUT} s: {filename} was skipped."
        )
    try:
        yield
    finally:
        lock.release()


CROCO_INTS = ["N_PROF", "N_LEVELS", "CYCLE_NUMBER"]
CROCO_STRS = ["DB_NAME", "PLATFORM_NUMBER"]


def field_type(p, int_names, int_type, str_names):
    """pyarrow type of parameter p in a CrocoLake or Argo schema"""
    if p in int_names:
        return int_type
    if "_QC" in p:
        return pa.uint8()
    if p in ["LATITUDE", "LONGITUDE"]:
        return pa.float64()
    if p in ["JULD", "DATE_UPDATE"]:
        return pa.timestamp("ns")
    if "DATA_MODE" in p or p in str_names:
        return pa.string()
    return pa.float32()


class Converter:
    """class Converter: methods to generate parquet schemas for different
    databases and different versions

    Subclasses set DB to the database they convert; they can then be built
    from either a config dictionary or a db_type alone.
    """

    DB = None

    def __init__(self, config=None, db_type=None):
        """Constructor

        Arguments:

        config -- configuration dictionary, it must contains at least db and
                  db_type; other values as below; if any value is not specified,
                  defaults in datasets.yaml are used; vice versa, if a values is
                  specified, the corresponging entry in datasets.yaml is
                  overwritten with the user-specified value
        db_type -- with no config, the database type of DB to convert

        db            -- database name to generate schema for
        db_type       -- type of database desired (PHY or BGC parameters)
        input_path    -- path to file(s) to be converted
        outdir_pq     -- path to directory to output converted database
        outdir_schema -- path to directory to output schema(s)
        fname_pq      -- name of the parquet file to be generated
        add_derived_vars -- flag to add derived variables to the database
        overwrite     -- flag to overwrite existing parquet files
        tmp_path      -- path to temporary directory to store intermediate files
        """

        if config is None and db_type is not None and self.DB is not None:
            config = {"db": self.DB, "db_type": db_type.upper()}
        if config is None:
            raise ValueError("No config argument provided.")
        if self.DB is not None and config.get("db") != self.DB:
            raise ValueError(f"Database must be {self.DB}.")

        self.db = config["db"]
        self.db_type = config["db_type"].upper()
        key = self.db + "_" + self.db_type
        config_disk = cfgp.get_config_paths_db_dict(key)
        read_keys = [k for k in config_disk if k not in config]
        for k in ["db", "db_type"]:
            if read_keys and config[k] != config_disk[k]:
                warnings.warn(
                    f"User-specified and config file are not matching at key {k} (got {config[k]} and {config_disk[k]}), the user-specified value {config[k]} is used"
                )
        config.update({k: config_disk[k] for k in read_keys})
        self.config = config
        print("Converter configuration:", config)

        if self.db not in db_names.databases:
            raise ValueError("Database db must be one of " + str(db_names.databases))
        if self.db_type not in ["PHY", "BGC"]:
            raise ValueError("Database db must be one of " + str(["PHY", "BGC"]))

        path_field = lambda name: cfgp.get_config_paths_field(key, name)
        input_path = path_field("input_path")
        if input_path is None:
            raise ValueError("No input file path provided.")
        self.input_path = Path(input_path)
        if not any(self.input_path.iterdir()):
            raise ValueError(
                f"Input folder {input_path} is empty. If you are using datasets.yaml, is the relative path correct?"
            )
        self.outdir_schema = Path(path_field("outdir_schema") or "./schemas")
        self.outdir_pq = Path(path_field("outdir_pq") or "./parquet")

        fname_pq = config["fname_pq"]
        if fname_pq is None:
            self.fname_pq = key + ".parquet"
        else:
            self.fname_pq = fname_pq.removesuffix(".parquet")
            if self.db_type not in self.fname_pq:
                self.fname_pq += "_" + self.db_type
        tmp_path = config["tmp_path"]
        self.tmp_path = Path(
            cfgp.resolve_config_path(tmp_path) if tmp_path else "./tmp"
        )
        self.add_derived_vars = config["add_derived_vars"]
        self.overwrite = config["overwrite"]

        self.generate_reference_schema()
        self.generate_dtypes_maps()

        # This should be false unless you're using from_delayed to generate the
        # dask dataframe
        self.call_guess_schema = False

        # unit conversions to apply, {column: units_conversion key}
        self.cols_to_convert = {}

    # ------------------------------------------------------------------------------#
    ## Generate maps
    def generate_dtypes_maps(self):
        """Generate dictionaries containing maps to convert names of pyarrow
        dtypes between pandas and pyarrow backends"""

        names = ["int8", "int16", "int32", "int64", "uint8", "uint16", "uint32"]
        names += ["uint64", "bool_", "float32", "float64", "string"]
        self.pa2pd_dtype_map = {
            getattr(pa, n)(): n.rstrip("_") + "[pyarrow]" for n in names
        }
        self.pa2pd_dtype_map[pa.timestamp("ns")] = pd.ArrowDtype(pa.timestamp("ns"))

        # multiple names map to the same dtype in pandas, and they might not be
        # the same used when going from pyarrow to pandas
        self.pd2pa_dtype_map = {v: k for k, v in self.pa2pd_dtype_map.items()}
        self.pd2pa_dtype_map["timestamp[ns][pyarrow]"] = pa.timestamp("ns")
        self.pd2pa_dtype_map["float[pyarrow]"] = pa.float32()
        self.pd2pa_dtype_map["double[pyarrow]"] = pa.float64()
        self.pd2pa_dtype_map[pd.StringDtype("pyarrow")] = pa.string()

    # ------------------------------------------------------------------------------#
    ## Convert file
    def convert(self, filenames=None, filepath=None):
        """Convert filename to parquet. This executes all the steps needed from
        reading to converting to storing, and might not work for non-simple
        workflows. You can still refer to it to build your own workflow.
        """

        if filenames is None:
            guess_path = self.input_path if filepath is None else filepath
            warnings.warn(f"Filename(s) not provided, guessing from {guess_path}")
            filenames = [p.name for p in Path(guess_path).iterdir()]
        if isinstance(filenames, str):
            filenames = [filenames]

        ddf = self.read_to_ddf(flist=filenames, lock=Lock())
        if self.add_derived_vars:
            ddf = self.add_derived_variables(ddf)
        self.finalize_and_store(ddf, sort=True)

    def finalize_and_store(self, ddf, sort):
        """Convert units, reorder columns, drop duplicates, (sort) and store"""
        # Materialize here to prevent later shuffles (drop_duplicates,
        # sort_rows) to silently re-applying the conversion multiple times
        ddf = self.convert_units(ddf).persist()
        # persisting each stage keeps sort_values (to find divisions),
        # repartition (to measure sizes) and to_parquet from each recomputing
        # the stages before them
        ddf = self.reorder_columns(ddf).drop_duplicates().persist()
        if sort:
            ddf = self.sort_rows(ddf).persist().repartition(partition_size="300MB")
        self.to_parquet(ddf)

    # ------------------------------------------------------------------------------#
    ## Re-order columns
    def reorder_columns(self, ddf):
        """Re-order columns to have DB_NAME, JULD, LATITUDE, LONGITUDE,
        PLATFORM_NUMBER, CYCLE_NUMBER first"""

        first = ["DB_NAME", "JULD", "LATITUDE", "LONGITUDE"]
        first += ["PLATFORM_NUMBER", "CYCLE_NUMBER"]
        return ddf[first + [c for c in ddf.columns if c not in first]]

    # ------------------------------------------------------------------------------#
    ## Read files with delayed reader and processor into a dask dataframe
    def read_delayed(self, flist, lock, process, **kwargs):
        """Read each file in flist with the delayed self.read_to_df, process it
        with the delayed process(df, invars) and gather all in a dask dataframe"""

        warn_if_no_lock(lock)
        results = [process(*self.read_to_df(f, lock, **kwargs)) for f in flist]
        # persisting stores the intermediate result in memory and prevents the
        # task graph from becoming too large
        ddf = dd.from_delayed(results).persist()
        self.call_guess_schema = True
        return ddf

    # ------------------------------------------------------------------------------#
    ## Open a netCDF file
    @contextmanager
    def open_nc(self, filename, lock, path=None, **kwargs):
        """Open netCDF file (excluding relative path) in path (default:
        input_path) with xarray, holding lock (if any) while it is open"""

        warn_if_no_lock(lock)
        if filename is None:
            raise ValueError(f"No filename provided for {self.db} database.")
        input_fname = Path(path or self.input_path) / filename
        print("Reading file: ", input_fname)
        with hold_lock(lock, input_fname), xr.open_dataset(input_fname, **kwargs) as ds:
            yield ds

    # ------------------------------------------------------------------------------#
    ## Read a single csv file into a dask dataframe
    def read_to_ddf(self, flist=None, lock=None):
        if len(flist) > 1:
            raise ValueError(
                f"{self.db} database must be read from a single file. Please check your input."
            )
        return self.read_to_df(flist[0], lock)

    def read_csv(self, filename, **kwargs):
        """Read csv file (default: DEFAULT_FILE) relative to input_path"""
        input_fname = self.input_path / (filename or self.DEFAULT_FILE)
        print(f"Reading {self.db} file: ", input_fname)
        # low_memory=False as these are small databases
        kwargs |= dict(assume_missing=True, header=0, low_memory=False, delimiter=",")
        return dd.read_csv(input_fname, dtype_backend="pyarrow", **kwargs)

    # ------------------------------------------------------------------------------#
    ## Guess schema
    def guess_schema(self, ddf):
        """Guess schema from dask dataframe. It seems that dataframes build from
        delayed objects do not trigger computations the same ways as those build
        from from_map, and they do not know the schema that is generated during
        standardizing. The dataframe though has the right dtypes and names, so
        we generate it here.
        This is a workaround that should be made more robust in the future.
        """
        return pa.schema(
            [pa.field(k, self.pd2pa_dtype_map[t]) for k, t in ddf.dtypes.items()]
        )

    # ------------------------------------------------------------------------------#
    ## Store file to parquet version
    def to_parquet(self, df):

        schema_pq = self.guess_schema(df) if self.call_guess_schema else self.schema_pq
        print(f"Saving {self.db}, {self.db_type} version, to {self.outdir_pq}")
        self.outdir_pq.mkdir(parents=True, exist_ok=True)
        if any(self.outdir_pq.iterdir()) and not self.overwrite:
            raise ValueError(
                "Folder exists and contains files. Overwrite is set to False, but no append is possible. Please remove the folder or set overwrite to True."
            )

        name_function = lambda x: f"{self.fname_pq}_{x:03d}.parquet"
        df.to_parquet(
            self.outdir_pq,
            name_function=name_function,
            overwrite=True,
            schema=schema_pq,
            **PARQUET_KW,
        )

    # ------------------------------------------------------------------------------#
    ## Generating schema
    def generate_reference_schema(self, vars_schema=None):

        if vars_schema not in [None, "QC", "_ALL"]:
            raise ValueError("vars_schema must be 'QC' or '_ALL'.")
        vars_schema = vars_schema == "_ALL"
        name = "CROCOLAKE_" + self.db_type + ("_ALL" if vars_schema else "_QC")
        self.fields = [
            pa.field(p, field_type(p, CROCO_INTS, pa.int32(), CROCO_STRS))
            for p in db_params.params[name]
        ]
        self.reference_schema = pa.schema(self.fields)
        self.reference_schema_name = name + "_schema.metadata"

    # ------------------------------------------------------------------------------#
    ## Generating schema
    def generate_schema(self, param_names):
        """Generate consistent pyarrow and pandas schema. The pandas schema is
        used to standardize the dataframes, while the pyarrow schema is used to
        store the parquet files. If your data is already in pyarrow format, you
        still need to call this function to generate the pyarrow schema for
        storage later, but you probably won"t need to use the pandas schema

        Argument:
        param_names -- list of parameter names in the dataframe

        Generates:

        schema_pq -- pyarrow schema with all the variables in both param_names
                     and the reference schema
        schema_pd -- pandas schema equivalent to schema_pq
        """

        names = self.reference_schema.names
        if not any(n in param_names for n in names):
            raise Exception(
                "All fields removed from schema. Are you sure you renamed the dataframe's columns to CROCOLAKE's standard names?"
            )
        self.schema_pq = pa.schema([f for f in self.fields if f.name in param_names])
        self.schema_pd = self.__translate_pq_to_pd(self.schema_pq)

    # ------------------------------------------------------------------------------#
    ## Convert parquet schema to pandas
    def standardize_data(self, data):
        """Standardize pandas dataframe to schema consistent across databases

        Argument:
        data -- pandas or dask dataframe

        Returns:
        data -- homogenized pandas dataframe
        """

        rename_map = db_params.params[self.db + "2CROCOLAKE"]
        croco_vars = db_params.params["CROCOLAKE_" + self.db_type + "_QC"]

        # rename, and drop columns that are not of interest for CrocoLake
        data = data.rename(columns=rename_map)
        data = data.drop(columns=[c for c in data.columns if c not in croco_vars])

        # add <NA> for columns in CROCOLAKE but not in data; this is needed
        # when different files for the same original database do not have the
        # same variables (e.g. some Spray Gliders do not have doxy and others
        # do)
        renamed = set(rename_map.values()) - set(data.columns)
        for col in [c for c in croco_vars if c in renamed]:
            if not any(item in col for item in ["QC", "ERROR", "DB_NAME"]):
                data[col] = pd.NA

        # add <NA> for missing error and QC columns
        for col in data.columns.to_list():
            for sfx in ["_ERROR", "_QC"]:
                if col + sfx in croco_vars and col + sfx not in data.columns:
                    data[col + sfx] = pd.NA
        data["DB_NAME"] = self.db
        # the new columns get their dtypes from the schema
        data = self._wrap_longitude(data)

        self.generate_schema(data.columns.to_list())
        data = data.astype(self.schema_pd)
        if isinstance(data, dd.DataFrame):
            data = data.persist()
        return data

    # ------------------------------------------------------------------------------#
    ## wrap LONGITUDE in -180,+180 range
    def _wrap_longitude(
        self, df, shift_range=False, shift_value=None, ignore_range=False
    ):
        """Enforce uniformity for longitude measurements to be in [-180,180) range

        Arguments:
        df -- pandas or dask dataframe

        Returns:
        df -- pandas or dask dataframe with longitude column in the range
              [-180, 180)
        """

        flag_pd = isinstance(df, pd.DataFrame)
        lon_min, lon_max = dask.compute(df["LONGITUDE"].min(), df["LONGITUDE"].max())

        # it might be that this dataset uses LONGITUDE in [0,360) range instead
        # of [-180,180). The converter expects the latter range by default, so
        # the user should be warned or the range shifted if requested
        if lon_min >= 0 and 180 <= lon_max <= 360:
            if shift_range:
                if flag_pd:
                    df = df.copy()
                shift = -180 if shift_value is None else shift_value
                df["LONGITUDE"] = df["LONGITUDE"] + shift
            elif not ignore_range:
                raise ValueError(
                    "LONGITUDE values are in [0,360) range, while the converter expects them in [-180,180) range. Either convert LONGITUDE values to [-180,180) range with the argument shift_range=True, or ignore at your own risk with ignore_range=True."
                )

        def modulo_longitude(df):
            # safe to re-run: (x-180) % 360 - 180 is the identity on [-180,180)
            # this turns 180 into -180
            #
            # not elegant but pyarrow backend does not support modulo operator
            df = df.copy()
            lon = (df["LONGITUDE"].astype("float64") - 180) % 360 - 180
            df["LONGITUDE"] = lon.astype("float64[pyarrow]")
            return df

        if flag_pd:
            return modulo_longitude(df)
        return df.map_partitions(modulo_longitude, meta=df)

    # ------------------------------------------------------------------------------#
    ## Convert parquet schema to pandas
    def __translate_pq_to_pd(self, schema_pq):
        """Convert parquet schema to pandas schema"""

        pa2pd = self.pa2pd_dtype_map
        return {
            n: pa2pd[d] if d in pa2pd else d.to_pandas_dtype()
            for n, d in zip(schema_pq.names, schema_pq.types)
        }

    # ------------------------------------------------------------------------------#
    ## Compute derived variables
    def compute_derived_variables(self, df):
        """Row-computed derived variables

        Arguments:
        df  --  dataframe (needed to use this function with dd.map_partitions)

        Returns:
        df -- dataframe containign absolute salinity (PSU), conservative
              temperature (degrees Celsius), and potential density anomaly with
              reference pressure of 1000 dbar (kg/m^3)
        """
        # prevents pandas from raising SettingWithCopyWarning.
        df = df.copy()
        sa = gsw.conversions.SA_from_SP(
            df["PSAL"], df["PRES"], df["LONGITUDE"], df["LATITUDE"]
        ).astype("float32[pyarrow]")
        df["ABS_SAL_COMPUTED"] = sa
        ct = gsw.conversions.CT_from_t(sa, df["TEMP"], df["PRES"])
        df["CONSERVATIVE_TEMP_COMPUTED"] = ct.astype("float32[pyarrow]")
        sigma1 = gsw.density.sigma1(sa, df["CONSERVATIVE_TEMP_COMPUTED"])
        df["SIGMA1_COMPUTED"] = sigma1.astype("float32[pyarrow]")
        return df

    # ------------------------------------------------------------------------------#
    ## Add derived variables
    def add_derived_variables(self, ddf):
        """Add absolute salinity, conservative temperature, and potential
        density anomaly to dataframe, and to the schemas for storing to parquet

        Argument:
        ddf  --  dask dataframe containing practical salinity, temperature, and
                 pressure

        Returns:
        ddf  --  updated dask dataframe
        """

        # Add columns that will be created or dask might not find the metadata
        # when building the graph
        meta = dict(ddf.dtypes.items())
        new_cols = [col for col in DERIVED_VARS if col not in ddf.columns]
        meta.update({col: "float32[pyarrow]" for col in new_cols})
        if hasattr(self, "schema_pq"):
            for col in new_cols:
                self.schema_pq = self.schema_pq.append(pa.field(col, pa.float32()))
            self.schema_pd = self.__translate_pq_to_pd(self.schema_pq)
        else:
            warnings.warn(NO_SCHEMA_WARNING)

        return ddf.map_partitions(self.compute_derived_variables, meta=meta)

    # ------------------------------------------------------------------------------#
    ## Add QC flags
    def add_qc_flags(self, df, param_names, qc_value):
        """Add QC flags for param_names; flags are assigned to the whole column

        Arguments:
        df  --  dataframe (needed to use this function with dd.map_partitions)
        param_names -- list of parameter names to add QC flags for
        qc_value -- value(s) to set for QC flags; scalar if same values is
        assigned to all parameters, otherwise it must be a list of the same
        length as param_names and ordered as param_names

        Returns:
        df -- dataframe with QC flags added
        """

        if not isinstance(qc_value, (list, int)):
            raise ValueError("QC value must be an integer or a list of integers.")
        for j, param in enumerate(param_names):
            param_qc = param + "_QC"
            if param_qc not in self.reference_schema.names:
                raise ValueError(param_qc + " not found in reference schema.")
            qc = qc_value[j] if isinstance(qc_value, list) else qc_value
            df[param_qc] = df[param].notna().map({True: qc, False: pd.NA})
            df[param_qc] = df[param_qc].astype("uint8[pyarrow]")
            if param_qc not in self.schema_pq.names:
                self.schema_pq = self.schema_pq.append(pa.field(param_qc, pa.uint8()))

        self.schema_pd = self.__translate_pq_to_pd(self.schema_pq)
        return df

    # ------------------------------------------------------------------------------#
    ## Pressure from depth
    def pressure_from_depth(self, df, lat):
        """Add column PRES (dbar) computed from the column depth (m, positive
        downwards) and the latitude column lat, with the Gibbs SeaWater (GSW)
        Oceanographic Toolbox of TEOS-10"""

        df["PRES"] = gsw.p_from_z(-df["depth"], df[lat])
        df["PRES"] = df["PRES"].astype("float32[pyarrow]")
        return df

    def standardize_from_depth(self, df, lat, qc_params):
        """Standardize dataframe with a depth column: compute pressure with
        pressure_from_depth, standardize data, set QC flag to 1 for qc_params,
        and sort columns by name"""

        df = self.pressure_from_depth(df, lat)
        df = Converter.standardize_data(self, df)
        df = self.add_qc_flags(df, qc_params, 1)
        return df[sorted(df.columns.tolist())]

    # ------------------------------------------------------------------------------#
    ## Number profiles
    def add_profile_number(self, ddf, cols, key, order, group, dtype):
        """Add column profile_nb, the progressive number (from 1) of each
        observation's profile within its platform. Use it when the source
        database has no suitable profile number; rename profile_nb to
        CYCLE_NUMBER in params["<DB>2CROCOLAKE"].

        The unique combinations of the columns cols are computed (one row per
        profile, a small table), sorted with order(), and numbered within each
        value of the column group. Each observation then gets the number of
        its profile, matched through key().

        Arguments:
        ddf   -- dask dataframe with the source columns
        cols  -- list of the columns that together identify one profile, e.g.
                 ["TimeSeriesSite", "CRUISE", "STNNBR", "CASTNO"] for SPOTS
        key   -- function (pandas dataframe -> pandas series) giving one
                 hashable value per row that identifies its profile, computed
                 from cols; e.g. the cols joined in a string
        order -- function (pandas dataframe of the unique profiles -> sorted
                 pandas dataframe) that sets the numbering order; it must be
                 deterministic so that the numbers are reproducible
        group -- column whose values are numbered separately, i.e. the
                 platform column that becomes PLATFORM_NUMBER
        dtype -- dtype of profile_nb, e.g. "int32"

        Returns:
        ddf -- dask dataframe with the column profile_nb added

        Example (SPOTS):

            def profile_key(df):
                return df[cols].fillna("").astype("string").agg("|".join, axis=1)

            order = lambda rows: rows.sort_values(cols)
            ddf = self.add_profile_number(
                ddf, cols, profile_key, order, "TimeSeriesSite", "int32"
            )
        """

        rows = order(ddf[cols].drop_duplicates().compute())
        numbers = dict(zip(key(rows), rows.groupby(group).cumcount() + 1))

        def assign_profile_number(df):
            df = df.copy()
            df["profile_nb"] = key(df).map(numbers).astype(dtype)
            return df

        meta = ddf._meta.copy()
        meta["profile_nb"] = pd.Series(dtype=dtype)
        return ddf.map_partitions(assign_profile_number, meta=meta)

    # ------------------------------------------------------------------------------#
    ## Keep values with good QC flags
    def mask_bad_values(self, df, flags, good):
        """Set to NA the values whose QC flag is not in good, and the flags
        themselves. Use it when the source database has a QC flag column for
        each value column.

        Arguments:
        df    -- pandas dataframe (use with dd.map_partitions for dask)
        flags -- dictionary {QC flag column: value column}
        good  -- list of the flag values to keep, e.g. [2]

        Returns:
        df -- copy of df with the bad values and flags set to NA
        """

        df = df.copy()
        for qc, value in flags.items():
            bad = ~df[qc].isin(good)
            df.loc[bad, qc] = pd.NA
            df.loc[bad, value] = pd.NA
        return df

    # ------------------------------------------------------------------------------#
    ## Merge columns from different sources
    def merge_sources(self, df, rename_map):
        """Merge the source columns that rename_map maps to the same CrocoLake
        column (e.g. the same variable measured by two sensors) into one
        column named as the CrocoLake column. Each row keeps the first value
        that is not NA, in the order of rename_map. The merged source columns
        are dropped; columns that no other column shares are left unchanged.

        Arguments:
        df         -- pandas dataframe, changed in place
        rename_map -- dictionary {source column: CrocoLake column}, e.g.
                      params["<DB>2CROCOLAKE"]

        Returns:
        df -- the dataframe with the merged columns
        """

        sources = defaultdict(list)
        for source, croco in rename_map.items():
            if source in df.columns:
                sources[croco].append(source)
        for croco, cols in sources.items():
            if len(cols) > 1:
                df[croco] = df[cols].bfill(axis=1).iloc[:, 0]
                df.drop(columns=[c for c in cols if c != croco], inplace=True)
        return df

    # ------------------------------------------------------------------------------#
    ## Remove row if all measurements are NA
    def remove_empty_rows(self, df, cols, bgc_cols=[]):
        """Remove rows with all NA values in the columns cols (and bgc_cols
        for BGC databases) that are in df"""
        cols = cols + (bgc_cols if self.db_type == "BGC" else [])
        return self.remove_all_NAs(df, [c for c in cols if c in df.columns])

    def remove_all_NAs(self, df, cols_to_check):
        """Remove rows with all NA values in cols_to_check"""

        return df.loc[~df[cols_to_check].isna().all(axis="columns")].reset_index(
            drop=True
        )

    # ------------------------------------------------------------------------------#
    ## Sort rows
    def sort_rows(self, df):
        """Sort dataframe's rows hierarchically by PLATFORM_NUMBER,
        CYCLE_NUMBER, and PRES. This should ensure that profiles are sorted
        correctly
        """
        return df.sort_values(
            by=["PLATFORM_NUMBER", "CYCLE_NUMBER", "PRES"], ignore_index=True
        )

    # ------------------------------------------------------------------------------#
    ## Convert units
    def convert_units(self, ddf):
        """Apply unit conversions defined in self.cols_to_convert."""

        for col, conversion_key in self.cols_to_convert.items():
            if conversion_key not in units_conversion.conversion_map:
                raise ValueError(f"No conversion defined for '{conversion_key}'")
            if col in ddf.columns:
                ddf = units_conversion.conversion_map[conversion_key](ddf, col)
            elif col in self.reference_schema.names:
                raise ValueError(
                    f"Expected column '{col}' not found in dataframe. This may indicate a typo or missing variable."
                )
        return ddf
