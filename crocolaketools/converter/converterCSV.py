#!/usr/bin/env python3

## @file converterCSV.py
#
#
## @author Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Fri 11 Dec 2026

##########################################################################
import dask.dataframe as dd

from crocolaketools.converter.converter import Converter

##########################################################################


class ConverterCSV(Converter):
    """class ConverterCSV: base class for databases distributed as a single
    csv file

    The file is read lazily into a dask dataframe, prepared with prepare_csv
    and standardized with standardize_data. Subclasses set:

    DEFAULT_FILE -- name of the csv file in input_path read when no filename
                    is given
    CSV_KWARGS   -- extra arguments to dask.dataframe.read_csv (e.g. dtypes)

    and override prepare_csv (optional) and standardize_data.
    """

    DEFAULT_FILE = None
    CSV_KWARGS = {}

    # ------------------------------------------------------------------------------#
    ## Read file to convert into a dask dataframe
    def read_to_df(self, filename=None, lock=None):
        """Read file (default: DEFAULT_FILE) into a standardized dask
        dataframe"""

        ddf = self.read_csv(filename, **self.CSV_KWARGS)
        return self.standardize_data(self.prepare_csv(ddf))

    def read_csv(self, filename, **kwargs):
        """Read csv file (default: DEFAULT_FILE) relative to input_path"""
        input_fname = self.input_path / (filename or self.DEFAULT_FILE)
        print(f"Reading {self.db} file: ", input_fname)
        # low_memory=False as these are small databases
        kwargs |= dict(assume_missing=True, header=0, low_memory=False, delimiter=",")
        return dd.read_csv(input_fname, dtype_backend="pyarrow", **kwargs)

    def prepare_csv(self, ddf):
        """Changes to the dataframe as read from the file before
        standardize_data, e.g. renaming legacy columns; default: none"""
        return ddf
