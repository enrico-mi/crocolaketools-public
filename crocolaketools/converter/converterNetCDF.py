#!/usr/bin/env python3

## @file converterNetCDF.py
#
#
## @author Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Fri 11 Dec 2026

##########################################################################
import dask

from crocolaketools.converter.converter import Converter

##########################################################################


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

    and implement dataset_to_df(ds) and a delayed process_df(df, invars).
    """

    ENGINE = "netcdf4"
    OPEN_KWARGS = {}

    # ------------------------------------------------------------------------------#
    ## Read netcdf files and convert them to dask dataframe
    def read_to_ddf(self, flist=None, lock=None, path=None):
        """Read list of netCDF files in path (default: input_path) into a dask
        dataframe of processed data"""
        check_nc(flist)
        return self.read_delayed(flist, lock, self.processor(), path=path)

    def processor(self):
        """Delayed function (df, invars) -> processed dataframe"""
        return self.process_df

    # ------------------------------------------------------------------------------#
    ## Read file to convert into a pandas dataframe
    @dask.delayed(nout=2)
    def read_to_df(self, filename=None, lock=None, path=None):
        """Read file (excluding relative path) in path (default: input_path)
        into a pandas dataframe; returns the dataframe and the list of
        variables in it"""

        kwargs = dict(engine=self.ENGINE, **self.OPEN_KWARGS)
        with self.open_nc(filename, lock, path, **kwargs) as ds:
            return self.dataset_to_df(ds)

    def dataset_to_df(self, ds):
        """Return the pandas dataframe of the variables of interest of the
        xarray dataset ds, and the list of those variables"""
        raise NotImplementedError
