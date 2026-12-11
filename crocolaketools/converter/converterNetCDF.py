#!/usr/bin/env python3

## @file converterNetCDF.py
#
#
## @author Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Fri 11 Dec 2026

##########################################################################
import functools
import warnings

import dask
import numpy as np
import xarray as xr
from dask.distributed import Lock

from crocolaketools.converter.converter import Converter

##########################################################################

# progress messages of the long-running convert
print = functools.partial(print, flush=True)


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


def check_nc(flist):
    """Raise ValueError if a file name in flist does not end with .nc"""
    for fname in flist:
        if not fname.endswith(".nc"):
            raise ValueError(f"{fname} does not end with '.nc'.")


class ConverterNetCDF(Converter):
    """class ConverterNetCDF: base class for databases distributed as netCDF
    files

    convert() is the only conversion path. It splits each file along SPLIT_DIM
    into pieces of at most split_size, reads each piece into a pandas
    dataframe (dataset_to_df) and processes it (process_df) in dask tasks,
    and gathers all pieces in one dask dataframe. A file that fits in one
    piece is read in place; the pieces of larger files are written to
    tmp_path, which is removed at the end. dask does not convert large xarray
    datasets to dataframes efficiently, so large files must be split.

    Subclasses implement the data transformation only:

    dataset_to_df(ds)       -- pandas dataframe of the variables of interest
                               of the xarray dataset ds, and the list of them
    process_df(df, invars)  -- the dataframe standardized to CrocoLake
    file_attrs(ds)          -- optional: values that describe a whole file
                               (e.g. its first timestamp); dataset_to_df finds
                               them in ds.attrs of each of the file's pieces

    and describe the files:

    ENGINE             -- xarray engine to open the files with
    OPEN_KWARGS        -- extra arguments to xarray.open_dataset
    SPLIT_DIM          -- dimension to split the files along (None: the files
                          are never split)
    SPLIT_SIZE_KEY     -- datasets.yaml key with the size of each piece
    DEFAULT_SPLIT_SIZE -- size of each piece when datasets.yaml does not set
                          one; None does not split the files
    """

    ENGINE = "netcdf4"
    OPEN_KWARGS = {}
    SPLIT_DIM = None
    SPLIT_SIZE_KEY = "split_size"
    DEFAULT_SPLIT_SIZE = None

    def __init__(self, config=None, db_type=None):
        super().__init__(config, db_type)
        # Converter.__init__ fills config from datasets.yaml, so read after it
        self.split_size = self.config.get(self.SPLIT_SIZE_KEY, self.DEFAULT_SPLIT_SIZE)
        # True while tmp_path holds pieces written by this converter
        self.tmp_created = False

    # ------------------------------------------------------------------------------#
    ## Convert files
    def convert(self, filenames=None, between=None):
        """Convert the netCDF files filenames (default: all in input_path) to
        parquet.

        between -- optional function called after splitting the files and
                   before converting them, e.g. to restart the dask client to
                   free memory

        tmp_path is removed at the end if this call created it, also on
        failure; then the original exception is raised.
        """

        if filenames is None:
            filenames = sorted(p.name for p in self.input_path.iterdir())
        elif isinstance(filenames, str):
            filenames = [filenames]
        check_nc(filenames)

        try:
            pieces = self.split_files(filenames)
            if between is not None:
                between()
            # created after between, which may replace the dask client
            ddf = self.read_delayed(pieces, Lock(), dask.delayed(self.process_df))
            if self.add_derived_vars:
                ddf = self.add_derived_variables(ddf)
            self.finalize_and_store(ddf, sort=True)
        except BaseException:
            if self.tmp_created:
                print(f"{self.db_type} conversion failed, removing temporary files...")
                # keep the original exception
                try:
                    self.cleanup()
                except Exception as cleanup_error:
                    print(
                        f"Warning: could not remove temporary path "
                        f"{self.tmp_path}: {cleanup_error}. Remove it by "
                        "hand before the next run."
                    )
            raise

        if self.tmp_created:
            print("Removing temporary files...")
            self.cleanup()

    # ------------------------------------------------------------------------------#
    ## Read a piece of a file into a pandas dataframe
    @dask.delayed(nout=2)
    def read_to_df(self, piece, lock=None):
        """Read piece, a (path, attrs) pair from split_files, into a pandas
        dataframe; returns the dataframe and the list of variables in it"""

        path, attrs = piece
        kwargs = dict(engine=self.ENGINE, **self.OPEN_KWARGS)
        with self.open_nc(path.name, lock, path.parent, **kwargs) as ds:
            ds.attrs.update(attrs)
            return self.dataset_to_df(ds)

    def dataset_to_df(self, ds):
        """Return the pandas dataframe of the variables of interest of the
        xarray dataset ds, and the list of those variables"""
        raise NotImplementedError

    def process_df(self, df, invars):
        """Return the pandas dataframe df, with variables invars, standardized
        to the CrocoLake schema"""
        raise NotImplementedError

    def file_attrs(self, ds):
        """Values that describe the whole file of the dataset ds (opened with
        decode_times=False), added to ds.attrs of each of its pieces before
        dataset_to_df; default: none"""
        return {}

    # ------------------------------------------------------------------------------#
    ## Split files into pieces
    def split_files(self, flist):
        """Split each netCDF file in flist (names in input_path) along
        SPLIT_DIM into pieces of at most split_size.

        Returns the pieces as (path, attrs) pairs, attrs being file_attrs of
        the whole file. A file that fits in one piece is its own piece, read
        in place; the pieces of larger files are written to tmp_path.
        """
        return [piece for fname in flist for piece in self.split_file(fname)]

    def split_file(self, filename):
        """Pieces of the netCDF file filename in input_path, see split_files"""

        path = self.input_path / filename
        # decode_times=False: xarray >= 2025.1.2 fails to encode all-NaT
        # pieces; read_to_df decodes the times
        kwargs = dict(cache=False, engine=self.ENGINE, decode_times=False)
        with xr.open_dataset(path, **kwargs) as ds:
            attrs = self.file_attrs(ds)
            n = ds.sizes[self.SPLIT_DIM] if self.SPLIT_DIM is not None else 0
            size = self.split_size
            if self.SPLIT_DIM is None or not size or n <= size:
                return [(path, attrs)]

            self.make_tmp_path()
            print(f"Splitting {filename} into pieces of {size} {self.SPLIT_DIM}...")
            if self.SPLIT_DIM not in ds.coords:
                # without a coordinate, to_dataframe numbers the rows of each
                # piece from 0: keep their position in the whole file, which
                # dataset_to_df may use (OleanderXBT's CYCLE_NUMBER)
                ds = ds.assign_coords({self.SPLIT_DIM: np.arange(n)})
            for var_name, key in repair_str_attrs(ds):
                where = "global" if var_name is None else var_name
                print(f"Repaired non-UTF-8 attribute {where}:{key} in {filename}")
            pieces = []
            for j, start in enumerate(range(0, n, size)):
                piece = self.tmp_path / f"{filename[:-3]}_chunk_{j}.nc"
                ds_piece = ds.isel({self.SPLIT_DIM: slice(start, start + size)})
                ds_piece.load().to_netcdf(piece, engine="netcdf4")
                pieces.append((piece, attrs))
        return pieces

    def make_tmp_path(self):
        """Create tmp_path, unless this converter already did; refuse to use a
        tmp_path that exists, as it may hold another run's pieces"""

        if self.tmp_created:
            return
        if self.tmp_path.exists():
            raise ValueError(
                f"Temporary path {self.tmp_path} already exists. Please remove it before proceeding."
            )
        # FileExistsError if another run created it meanwhile
        self.tmp_path.mkdir(parents=True)
        self.tmp_created = True

    def cleanup(self):
        """Remove all content in temporary folders"""

        warnings.warn(f"The temporary folder {self.tmp_path} is being deleted.")
        for f in sorted(self.tmp_path.glob("*")):
            f.unlink()
        # not os.removedirs: it also removes empty parents
        self.tmp_path.rmdir()
        self.tmp_created = False
