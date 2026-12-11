#!/usr/bin/env python3

## @file test_converterNetCDF.py
#
# Tests for the file splitting of ConverterNetCDF, on the Saildrones fixtures:
# converting split files must give the same rows as converting the whole
# files, including CYCLE_NUMBER, which depends on each file's first timestamp.
#
##########################################################################
import threading

import pandas as pd
import pytest

from crocolaketools.converter.converterNetCDF import ConverterNetCDF, check_nc
from crocolaketools.converter.converterSaildrones import (
    MISSION_START_ATTR,
    ConverterSaildrones,
)

##########################################################################

#: rows per piece: the fixtures have about 50 rows, so each gives 3 pieces
SPLIT_SIZE = 20


def make_converter(tmp_path, name, split_size=None):
    converter = ConverterSaildrones(db_type="PHY")
    converter.outdir_pq = tmp_path / f"{name}_parquet"
    converter.tmp_path = tmp_path / f"{name}_tmp"
    converter.overwrite = True
    converter.split_size = split_size
    return converter


def read_sorted(path):
    df = pd.read_parquet(path, engine="pyarrow")
    return df.sort_values(list(df.columns), ignore_index=True)


def test_check_nc():
    check_nc(["a.nc", "b.nc"])
    with pytest.raises(ValueError, match="does not end with"):
        check_nc(["a.nc", "b.csv"])


def test_prepare_data_refuses_unsplittable(tmp_path):
    converter = make_converter(tmp_path, "whole")
    converter.SPLIT_DIM = None
    with pytest.raises(ValueError, match="cannot be split"):
        ConverterNetCDF.prepare_data(converter, lock=threading.Lock())
    assert not converter.tmp_path.exists()


def test_pieces_keep_mission_start_year(tmp_path):
    converter = make_converter(tmp_path, "split", SPLIT_SIZE)
    converter.prepare_data(lock=threading.Lock())
    pieces = sorted(converter.tmp_path.glob("*.nc"))
    assert len(pieces) > len(list(converter.input_path.glob("*.nc")))
    for piece in pieces:
        with converter.open_nc(piece.name, None, converter.tmp_path) as ds:
            assert ds.sizes["row"] <= SPLIT_SIZE
            assert ds.attrs[MISSION_START_ATTR] in (2019, 2024)
    converter.cleanup()


@pytest.mark.parametrize("dask_client", ["TESTS"], indirect=True)
def test_split_and_convert_matches_whole_files(tmp_path, dask_client):
    whole = make_converter(tmp_path, "whole")
    whole.convert()

    split = make_converter(tmp_path, "split", SPLIT_SIZE)
    calls = []
    split.split_and_convert(lock=threading.Lock(), between=lambda: calls.append(1))

    assert calls == [1]
    assert not split.tmp_path.exists()
    expected = read_sorted(whole.outdir_pq)
    assert len(expected) > 0
    assert expected["CYCLE_NUMBER"].nunique() > 1
    pd.testing.assert_frame_equal(read_sorted(split.outdir_pq), expected)
