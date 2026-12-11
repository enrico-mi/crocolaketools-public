#!/usr/bin/env python3

## @file daskTools.py
#
#
## @author Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Tue 20 Aug 2024

##########################################################################
import dask
import dask.dataframe as dd
import pyarrow as pa
import pyarrow.parquet as pq
import pandas as pd
import xarray as xr

import numpy as np
from pathlib import Path

# ignore pandas "educational" performance warnings
import warnings

warnings.simplefilter(action="ignore", category=pd.errors.PerformanceWarning)
from dask.distributed import print
from crocolaketools import db_params
from crocolaketools.converter.converter import PARQUET_KW

# import argopy requires some workaround to import erddapy because of versions
# mismatch
import erddapy.erddapy

if not hasattr(erddapy.erddapy, "_quote_string_constraints"):
    from erddapy.core.url import _quote_string_constraints

    erddapy.erddapy._quote_string_constraints = _quote_string_constraints
import argopy
from argopy.utils.casting import cast_Argo_variable_type

##########################################################################


class daskTools:
    """class daskTools:
    methods to convert the argo database to parquet format
    and that use the dask module
    """

    def __init__(
        self,
        db_type=None,
        out_dir=None,
        flist=None,
        schema_path="../schemas",
        chunk=None,
    ):
        """Constructor

        Arguments:
        db_type     -- "PHY" for physical Argo, "BGC" for biogeochemical Argo
        out_dir     -- destination directory for the converted database
        flist       -- list of paths to Argo files to be converted
        schema_path -- path to ArgoPHY_schema.metadata and ArgoBGC_schema.metadata
        chunk       -- number of files processed at a time by dask (default 2000)
        """

        if db_type not in ["PHY", "BGC"]:
            raise ValueError("db_type can only take values PHY or BGC.")
        self.db_type, self.flist, self.chunk = db_type, flist, chunk or 2000
        self.out_dir = Path(out_dir or "./ArgoParquet")
        default_schema = f"../schemas/Argo{db_type}_schema.metadata"
        self.schema_path = Path(schema_path or default_schema)
        self.schema = pq.read_schema(self.schema_path)
        types = zip(self.schema.names, self.schema.types)
        self.pd_dict = {n: self.__pa2pd(t) for n, t in types}
        self.VARS = sorted(db_params.params["Argo" + db_type])

    # ------------------------------------------------------------------------------#
    ## Delayed function to read an Argo profile into a dataframe with a prescribed
    ## schema
    @dask.delayed(nout=1)
    def read_argo(self, argo_file):
        """Read Argo file into dataframe

        Exceptions:
        if the Argo file cannot be read, the file name is printed to screen
        and returns an empty dataframe for compatibility when dask gathers
        returns from multiple workers
        """

        try:
            ds = self.open_argo(argo_file)

            # updating data modes for BGC argo floats data
            if "PARAMETER_DATA_MODE" in ds.data_vars:
                if not (ds["PARAMETER"].isel(N_CALIB=0) == ds["PARAMETER"]).all():
                    raise ValueError("PARAMETER not independent of N_CALIB.")
                ds = self.__assign_data_mode(ds)

            invars = list(set(self.VARS) & set(ds.data_vars))
            df = ds[invars].to_dataframe().reset_index()  # flatten dataframe
            print("Processing    " + str(argo_file))

        except Exception as e:
            print("Failed on " + str(argo_file) + " with exception:", e)
            df = pd.DataFrame({c: pd.Series(dtype=t) for c, t in self.pd_dict.items()})

        # ensures that all data frames have all the columns and in the same
        # order, with NaNs where not present, and the same dtypes, otherwise
        # to_parquet() gives error when appending
        return df.reindex(columns=self.VARS).astype(self.pd_dict)

    # ------------------------------------------------------------------------------#
    ## Performs conversion
    def open_argo(self, argo_file):
        """Open argo_file into memory as argopy's "argo" xarray engine does,
        but cast (the slow step) only the variables that are kept"""
        decode = dict(decode_timedelta=True, mask_and_scale=True, decode_cf=True)
        time_coder = xr.coders.CFDatetimeCoder(use_cftime=False)
        with xr.open_dataset(argo_file, decode_times=time_coder, **decode) as ds:
            keep = set(self.VARS) | {"PARAMETER", "PARAMETER_DATA_MODE"}
            ds = ds[[v for v in ds.data_vars if v in keep]].load()
        return cast_Argo_variable_type(ds)

    def convert_to_parquet(self, flist=None, out_dir=None, chunk=None):
        """Performs conversion by building compute graph and triggering
        operations

        Arguments:
        flist    -- list of paths to files to convert
        out_dir   -- output directory for the parquet database
        chunk    -- number of files processed at a time
        """

        flist = self.flist if flist is None else flist
        out_dir = self.out_dir if out_dir is None else out_dir
        chunk = self.chunk if chunk is None else chunk

        for j, start in enumerate(range(0, len(flist), chunk)):
            df = [self.read_argo(file) for file in flist[start : start + chunk]]
            df = dd.from_delayed(df).repartition(partition_size="300MB")
            # to_parquet() triggers execution of lazy functions; later chunks
            # append to the pre-existing partitions
            name_function = lambda x: f"Argo{self.db_type}_{x}.parquet"
            df.to_parquet(
                out_dir,
                name_function=name_function,
                append=j > 0,
                overwrite=j == 0,
                schema=self.schema,
                **PARQUET_KW,
            )

    # ------------------------------------------------------------------------------#
    ## Convert pyarrow datatypes to pandas datatype
    def __pa2pd(self, pa_dtype):
        """Convert pyarrow datatypes to pandas datatype, forcing pyarrow integers
        to null integers, as by default pyarrow's to_pandas_dtype() converts
        them to numpy integers, which cannot handle NaNs.
        """

        if pa.types.is_integer(pa_dtype):
            return pd.api.types.pandas_dtype(f"Int{pa_dtype.bit_width}")
        if pa.types.is_string(pa_dtype):
            return pd.StringDtype()
        return pa_dtype.to_pandas_dtype()

    # ------------------------------------------------------------------------------#
    ## Assign data mode to each parameter
    def __assign_data_mode(self, ds):
        """Spread 'PARAM_DATA_MODE' value across as many <PARAM>_DATA_MODE
        variables as N_PARAM in the dataset

        Arguments:
        ds    -- xarray Argo dataset

        Returns:
        ds    -- xarray Argo dataset with <PARAM>_DATA_MODE variables
        """

        shape = (ds.sizes["N_PROF"], ds.sizes["N_LEVELS"])
        modes = {
            v: np.full(shape, "", dtype=str) for v in self.VARS if "_DATA_MODE" in v
        }
        dims = ["N_PROF", "N_PARAM"]
        params = ds["PARAMETER"].isel(N_CALIB=0).transpose(*dims).values
        data_modes = ds["PARAMETER_DATA_MODE"].transpose(*dims).values
        skipped = {}  # ordered set
        for (j, p), param in np.ndenumerate(params):
            name = str(param).strip() + "_DATA_MODE"
            mode = str(data_modes[j, p]).strip()
            if name in modes and len(mode) > 1:
                raise ValueError("Data mode should be a one-character long string.")
            if name in modes:
                modes[name][j, :] = mode
            elif name != "_DATA_MODE":
                skipped[name] = None

        for v, mode in modes.items():
            ds[v] = xr.DataArray(mode, dims=["N_PROF", "N_LEVELS"])
        if skipped:
            print(
                f"Target variables miss, so no <PARAM>_DATA_MODE for: {list(skipped)}"
            )
        return ds
