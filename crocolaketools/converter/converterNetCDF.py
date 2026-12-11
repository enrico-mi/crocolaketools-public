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
from pathlib import Path

import dask
import xarray as xr

from crocolaketools.converter.converter import Converter, hold_lock, warn_if_no_lock

##########################################################################

# progress messages of the long-running split_and_convert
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

    Each file is read with xarray in a delayed task (dataset_to_df), the
    resulting pandas dataframe is processed in another delayed task
    (processor(), by default process_df), and all are gathered in one dask
    dataframe. Subclasses set:

    ENGINE      -- xarray engine to open the files with
    OPEN_KWARGS -- extra arguments to xarray.open_dataset

    and implement dataset_to_df(ds) and process_df(df, invars), a plain pandas
    function.

    Large files can be split along one dimension before converting them, as
    dask does not convert large xarray datasets to dataframes efficiently:

    SPLIT_DIM          -- dimension to split the files along (None: the files
                          cannot be split)
    SPLIT_SIZE_KEY     -- datasets.yaml key with the size of each piece
    DEFAULT_SPLIT_SIZE -- size of each piece when datasets.yaml does not set
                          one; None does not split the files

    When the files are split, split_and_convert() writes the pieces to
    tmp_path, converts them and removes tmp_path. Values that describe a whole
    file (e.g. its first timestamp) must be computed before splitting, in
    file_attrs(ds); they are stored as global attributes of each piece.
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

    # ------------------------------------------------------------------------------#
    ## Read netcdf files and convert them to dask dataframe
    def read_to_ddf(self, flist=None, lock=None, path=None):
        """Read list of netCDF files in path (default: tmp_path if the files are
        split, input_path otherwise) into a dask dataframe of processed data"""
        check_nc(flist)
        process = dask.delayed(self.processor())
        return self.read_delayed(flist, lock, process, path=path)

    def processor(self):
        """Function (df, invars) -> processed pandas dataframe, run in a dask
        task"""
        return self.process_df

    # ------------------------------------------------------------------------------#
    ## Read file to convert into a pandas dataframe
    @dask.delayed(nout=2)
    def read_to_df(self, filename=None, lock=None, path=None):
        """Read file (excluding relative path) in path (default: tmp_path if
        the files are split, input_path otherwise) into a pandas dataframe;
        returns the dataframe and the list of variables in it"""

        path = path or (self.tmp_path if self.split_size else None)
        kwargs = dict(engine=self.ENGINE, **self.OPEN_KWARGS)
        with self.open_nc(filename, lock, path, **kwargs) as ds:
            return self.dataset_to_df(ds)

    def dataset_to_df(self, ds):
        """Return the pandas dataframe of the variables of interest of the
        xarray dataset ds, and the list of those variables"""
        raise NotImplementedError

    # ------------------------------------------------------------------------------#
    ## Split large netcdf files
    def split_and_convert(self, flist=None, lock=None, between=None):
        """Split files (default: all in input_path) into tmp_path, convert the
        pieces and remove tmp_path.

        between -- optional function called after splitting and before
                   converting, e.g. to restart the dask client to free memory

        On failure, tmp_path is removed if this call created it, and the
        original exception is raised.
        """

        # on failure, remove tmp_path only if this run created it
        tmp_existed = self.tmp_path.exists()
        try:
            print("Creating temporary files...")
            self.prepare_data(flist, lock)
            print("Temporary files created.")
            if between is not None:
                between()
            print("Converting temporary files to parquet...")
            self.convert(filepath=self.tmp_path)
        except BaseException as e:
            # FileExistsError: another run created tmp_path meanwhile
            created_here = not tmp_existed and not isinstance(e, FileExistsError)
            if created_here and self.tmp_path.exists():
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

        print("Temporary files converted to parquet.")
        print("Removing temporary files...")
        self.cleanup()

    def prepare_data(self, flist=None, lock=None, split_size=None):
        """Split each netCDF file in flist (default: all in input_path) along
        SPLIT_DIM into pieces of split_size (default: self.split_size) and
        save them in tmp_path

        Arguments:
        flist -- list of files to process
        lock -- dask lock to use for concurrency
        split_size -- size of each piece along SPLIT_DIM
        """

        if self.SPLIT_DIM is None:
            raise ValueError(f"{self.db} files cannot be split.")
        if self.tmp_path.exists():
            raise ValueError(
                f"Temporary path {self.tmp_path} already exists. Please remove it before proceeding."
            )
        self.tmp_path.mkdir(parents=True)
        warn_if_no_lock(lock)
        if flist is None:
            flist = [p.name for p in self.input_path.iterdir()]
        check_nc(flist)
        for fname in flist:
            self.prepare_nc(fname, lock, split_size)

    def prepare_nc(self, filename, lock, split_size=None):
        """Split a netCDF file (excluding relative path) into pieces of
        split_size along SPLIT_DIM"""

        # decode_times=False: xarray >= 2025.1.2 fails to encode all-NaT
        # pieces; read_to_df decodes the times
        kwargs = dict(cache=False, engine=self.ENGINE, decode_times=False)
        input_fname = self.input_path / filename
        with xr.open_dataset(input_fname, **kwargs) as ds:
            dims = list(ds.sizes)
        # one dask chunk per piece, and no chunking along the other dimensions
        size = split_size or self.split_size
        chunks = dict.fromkeys(dims, -1) | {self.SPLIT_DIM: size}
        ds = xr.open_dataset(input_fname, chunks=chunks, **kwargs)
        for var_name, key in repair_str_attrs(ds):
            where = "global" if var_name is None else var_name
            print(f"Repaired non-UTF-8 attribute {where}:{key} in {filename}")
        with hold_lock(lock, filename):
            ds.attrs.update(self.file_attrs(ds))

        chunk_end = 0
        for j, size in enumerate(ds.chunks[self.SPLIT_DIM]):
            chunk_end += size
            self.store_chunks(
                ds, j, chunk_end - size, chunk_end, filename, self.tmp_path, lock
            )
        ds.close()

    def file_attrs(self, ds):
        """Values that describe the whole file of the dataset ds (opened with
        decode_times=False), stored as global attributes of each of its
        pieces; default: none. Compute them with scheduler="synchronous"."""
        return {}

    def store_chunks(self, ds, j, chunk_init, chunk_end, filename, tmp_path, lock):
        """Store j-th piece, [chunk_init, chunk_end) along SPLIT_DIM, of the
        (chunked) xarray dataset ds read from filename to tmp_path"""

        chunk_filepath = Path(tmp_path) / f"{filename[:-3]}_chunk_{j}.nc"
        # hold lock to avoid concurrency issues on ds; load into memory the
        # slice of ds that corresponds to chunk, pinned to the synchronous
        # scheduler so it stays local and the open file handle in ds is never
        # serialized to a worker
        with hold_lock(lock, filename):
            ds_tmp = ds.isel({self.SPLIT_DIM: slice(chunk_init, chunk_end)})
            ds_tmp = ds_tmp.compute(scheduler="synchronous")
            ds_tmp.to_netcdf(chunk_filepath, engine="netcdf4")

    def cleanup(self):
        """Remove all content in temporary folders"""

        warnings.warn(f"The temporary folder {self.tmp_path} is being deleted.")
        for f in sorted(self.tmp_path.glob("*")):
            f.unlink()
        # not os.removedirs: it also removes empty parents
        self.tmp_path.rmdir()
