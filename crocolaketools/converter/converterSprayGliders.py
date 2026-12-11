#!/usr/bin/env python3

## @file converterSprayGliders.py
#
#
## @author Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Tue 04 Feb 2025

##########################################################################
import warnings
import dask
from pathlib import Path
import pandas as pd
import xarray as xr
from crocolaketools import db_params
from crocolaketools.converter.converter import Converter, hold_lock, warn_if_no_lock

##########################################################################

#: Profiles per netCDF chunk when datasets.yaml does not say.
DEFAULT_CHUNK_PROFILE = 5000


def repair_str_attrs(ds):
    """Replace lone surrogates in the str attributes of ds, in place.

    h5netcdf reads UTF-8 bytes stored in an ASCII-typed HDF5 string as lone
    surrogates (e.g. an em dash becomes \\udce2\\udc80\\udc94), which the netCDF4
    writer refuses. Re-encoding with surrogateescape restores the original
    bytes; bytes that are not valid UTF-8 become U+FFFD. Valid strings are
    unchanged.

    Returns the list of repaired attributes as (variable, attribute) pairs;
    variable is None for global attributes.
    """
    repaired = []
    targets = [(None, ds.attrs)] + [(name, ds[name].attrs) for name in ds.variables]
    for var_name, attrs in targets:
        for key, value in attrs.items():
            if not isinstance(value, str):
                continue
            fixed = value.encode("utf-8", "surrogateescape").decode("utf-8", "replace")
            if fixed != value:
                attrs[key] = fixed
                repaired.append((var_name, key))
    return repaired


class ConverterSprayGliders(Converter):
    """class ConverterSprayGliders: methods to generate parquet schemas for
    Spray Gliders netCDF files
    """

    DB = "SprayGliders"

    def __init__(self, config=None, db_type=None):
        super().__init__(config, db_type)
        # Converter.__init__ fills config from datasets.yaml, so read after it
        self.chunk_profile = self.config.get("chunk_profile", DEFAULT_CHUNK_PROFILE)

    # ------------------------------------------------------------------------------#
    ## Chunk large netcdf files
    def prepare_data(self, flist=None, lock=None, chunk_profile=None):
        """Read list of netCDF files and chunk them and save them into smaller
        files. This is because dask is not efficient at lazingly converting dask
        arrays to dask dataframes.

        Arguments:
        flist -- list of files to process
        lock -- dask lock to use for concurrency
        chunk_profile -- profiles per chunk
                         (default: chunk_profile in datasets.yaml, else 5000)
        """

        if self.tmp_path.exists():
            raise ValueError(
                f"Temporary path {self.tmp_path} already exists. Please remove it before proceeding."
            )
        self.tmp_path.mkdir(parents=True)
        warn_if_no_lock(lock)
        if flist is None:
            flist = [p.name for p in self.input_path.iterdir()]
        for fname in flist:
            if not fname.endswith(".nc"):
                raise ValueError(f"{fname} does not end with '.nc'.")
            self.prepare_nc(fname, lock, chunk_profile)

    # ------------------------------------------------------------------------------#
    ## Chunk large netcdf files
    def prepare_nc(self, filename, lock, chunk_profile=None):
        """Take a netCDF file (excluding relative path) and chunk it into
        smaller files of chunk_profile profiles each"""

        # chunking is empirical to force small chunks; decode_times=False:
        # xarray >= 2025.1.2 fails to encode all-NaT chunks; read_to_df decodes
        # the times
        profile = chunk_profile or self.chunk_profile
        chunks = dict(profile=profile, depth=-1, trajectory=-1)
        kwargs = dict(cache=False, engine="h5netcdf", decode_times=False)
        ds = xr.open_dataset(self.input_path / filename, chunks=chunks, **kwargs)
        for var_name, key in repair_str_attrs(ds):
            where = "global" if var_name is None else var_name
            print(f"Repaired non-UTF-8 attribute {where}:{key} in {filename}")

        for chunk_dim, sizes in ds.chunks.items():
            if len(sizes) > 1 and chunk_dim != "profile":
                raise ValueError(
                    f"Chunking on {chunk_dim} is not supported; chunking is allowed only on profile."
                )
        chunk_end = 0
        for j, size in enumerate(ds.chunks["profile"]):
            chunk_end += size
            self.store_chunks(
                ds, j, chunk_end - size, chunk_end, filename, self.tmp_path, lock
            )
        ds.close()

    # ------------------------------------------------------------------------------#
    ## Store netcdf chunks
    def store_chunks(self, ds, j, chunk_init, chunk_end, filename, tmp_path, lock):
        """Store j-th chunk, profiles [chunk_init, chunk_end), of the (chunked)
        xarray dataset ds read from filename to tmp_path"""

        chunk_filepath = Path(tmp_path) / f"{filename[:-3]}_chunk_{j}.nc"
        # hold lock to avoid concurrency issues on ds; load into memory the
        # slice of ds that corresponds to chunk, pinned to the synchronous
        # scheduler so it stays local and the open h5netcdf handle in ds is
        # never serialized to a worker
        with hold_lock(lock, filename):
            ds_tmp = ds.isel(profile=slice(chunk_init, chunk_end))
            ds_tmp = ds_tmp.compute(scheduler="synchronous")
            ds_tmp.to_netcdf(chunk_filepath, engine="netcdf4")

    # ------------------------------------------------------------------------------#
    ## Read netcdf files and convert them to dask dataframe
    def read_to_ddf(self, flist=None, lock=None, path=None):
        """Read list of netCDF files into a dask dataframe of processed data"""
        return self.read_delayed(flist, lock, self.process_df, path=path)

    # ------------------------------------------------------------------------------#
    ## Read file to convert into a pandas dataframe
    @dask.delayed(nout=2)
    def read_to_df(self, filename=None, lock=None, path=None):
        """Read file (excluding relative path) in path (default: tmp_path) into a
        pandas dataframe; returns the dataframe and the list of variables in it
        """

        with self.open_nc(
            filename, lock, path or self.tmp_path, engine="h5netcdf"
        ) as ds:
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

    # ------------------------------------------------------------------------------#
    ## Clean up temporary files
    def cleanup(self):
        """Remove all content in temporary folders"""

        warnings.warn(f"The temporary folder {self.tmp_path} is being deleted.")
        for f in sorted(self.tmp_path.glob("*")):
            f.unlink()
        # not os.removedirs: it also removes empty parents
        self.tmp_path.rmdir()
