#!/usr/bin/env python3

## @file test_converterNetCDF.py
#
# Tests for the conversion path of ConverterNetCDF on the Saildrones,
# OleanderXBT and SprayGliders fixtures: converting split files must give the
# same rows as converting the whole files, including the Saildrones
# CYCLE_NUMBER, which depends on each file's first timestamp; a file that fits
# in one piece is read in place; tmp_path is removed at the end.
#
##########################################################################
import threading
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from crocolaketools.converter import converterNetCDF
from crocolaketools.converter.converterNetCDF import check_nc
from crocolaketools.converter.converterOleanderXBT import ConverterOleanderXBT
from crocolaketools.converter.converterSaildrones import (
    MISSION_START_ATTR,
    ConverterSaildrones,
)
from crocolaketools.converter.converterSprayGliders import ConverterSprayGliders

##########################################################################

#: converter, and size of each piece that splits every fixture file into
#: several pieces (Saildrones: ~50 rows, OleanderXBT: 5 and 9 profiles,
#: SprayGliders: 12 profiles). OleanderXBT's profile has no coordinate and
#: its CYCLE_NUMBER is the profile position in the whole file.
SPLITS = {
    "Saildrones": (ConverterSaildrones, 20),
    "OleanderXBT": (ConverterOleanderXBT, 2),
    "SprayGliders": (ConverterSprayGliders, 5),
}


def make_converter(tmp_path, cls, name, split_size=None):
    converter = cls(db_type="PHY")
    converter.outdir_pq = tmp_path / f"{name}_parquet"
    converter.tmp_path = tmp_path / f"{name}_tmp"
    converter.overwrite = True
    converter.split_size = split_size
    return converter


def read_sorted(path):
    df = pd.read_parquet(path, engine="pyarrow")
    return df.sort_values(list(df.columns), ignore_index=True)


def input_files(converter):
    return sorted(p.name for p in converter.input_path.glob("*.nc"))


def test_check_nc():
    check_nc(["a.nc", "b.nc"])
    with pytest.raises(ValueError, match="does not end with"):
        check_nc(["a.nc", "b.csv"])


@pytest.mark.parametrize("split_size", [None, 10**9])
def test_file_in_one_piece_is_read_in_place(tmp_path, split_size):
    converter = make_converter(
        tmp_path, ConverterSaildrones, "whole", split_size=split_size
    )
    pieces = converter.split_files(input_files(converter))
    assert [path for path, _ in pieces] == [
        converter.input_path / f for f in input_files(converter)
    ]
    assert not converter.tmp_path.exists()


def test_unsplittable_files_are_read_in_place(tmp_path):
    converter = make_converter(tmp_path, ConverterSaildrones, "whole", split_size=20)
    converter.SPLIT_DIM = None
    pieces = converter.split_files(input_files(converter))
    assert len(pieces) == len(input_files(converter))
    assert not converter.tmp_path.exists()


def test_pieces_keep_mission_start_year(tmp_path):
    converter = make_converter(tmp_path, ConverterSaildrones, "split", 20)
    pieces = converter.split_files(input_files(converter))
    assert len(pieces) > len(input_files(converter))
    assert sorted(converter.tmp_path.glob("*.nc")) == sorted(p for p, _ in pieces)
    for path, attrs in pieces:
        with converter.open_nc(path.name, None, path.parent) as ds:
            assert ds.sizes["row"] <= 20
        assert attrs[MISSION_START_ATTR] in (2019, 2024)
    converter.cleanup()
    assert not converter.tmp_path.exists()


@pytest.mark.parametrize("name", list(SPLITS))
@pytest.mark.parametrize("dask_client", ["TESTS"], indirect=True)
def test_split_files_convert_like_whole_files(tmp_path, dask_client, name):
    cls, split_size = SPLITS[name]
    whole = make_converter(tmp_path, cls, "whole")
    whole.convert()

    split = make_converter(tmp_path, cls, "split", split_size)
    calls = []
    split.convert(between=lambda: calls.append(split.tmp_path.is_dir()))

    # between runs after the pieces are written, tmp_path is removed at the end
    assert calls == [True]
    assert not split.tmp_path.exists()
    expected = read_sorted(whole.outdir_pq)
    assert len(expected) > 0
    if name == "Saildrones":
        assert expected["CYCLE_NUMBER"].nunique() > 1
    pd.testing.assert_frame_equal(
        read_sorted(split.outdir_pq), expected, check_exact=True
    )


##########################################################################


class TestTmpPath:
    """convert() removes the tmp_path it created, also on failure, and
    refuses a tmp_path that exists."""

    @pytest.fixture(autouse=True)
    def thread_lock(self):
        # no dask client in these tests
        with patch.object(converterNetCDF, "Lock", threading.Lock):
            yield

    def test_read_failure_removes_tmp_path(self, tmp_path):
        converter = make_converter(tmp_path, ConverterSaildrones, "split", 20)
        converter.read_delayed = MagicMock(side_effect=RuntimeError("read broke"))
        with pytest.raises(RuntimeError, match="read broke"):
            converter.convert()
        assert not converter.tmp_path.exists()

    def test_split_failure_removes_tmp_path(self, tmp_path):
        converter = make_converter(tmp_path, ConverterSaildrones, "split", 20)
        with (
            patch("xarray.Dataset.to_netcdf", side_effect=OSError("disk full")),
            pytest.raises(OSError, match="disk full"),
        ):
            converter.convert()
        assert not converter.tmp_path.exists()

    def test_existing_tmp_path_kept(self, tmp_path):
        converter = make_converter(tmp_path, ConverterSaildrones, "split", 20)
        converter.tmp_path.mkdir()
        other_run_file = converter.tmp_path / "other_chunk_0.nc"
        other_run_file.write_bytes(b"another run")
        with pytest.raises(ValueError, match="already exists"):
            converter.convert()
        assert other_run_file.read_bytes() == b"another run"

    def test_cleanup_error_keeps_original_exception(self, tmp_path, capsys):
        """If cleanup() fails after a failed step, the step's exception is
        raised and the cleanup error is printed as a warning."""
        converter = make_converter(tmp_path, ConverterSaildrones, "split", 20)
        converter.read_delayed = MagicMock(side_effect=RuntimeError("read broke"))
        with (
            patch.object(converter, "cleanup", side_effect=OSError("cannot remove")),
            pytest.raises(RuntimeError, match="read broke") as exc,
        ):
            converter.convert()
        assert exc.value.__context__ is None
        out = capsys.readouterr().out
        assert "could not remove temporary path" in out
        assert "cannot remove" in out

    def test_cleanup_keeps_empty_parent(self, tmp_path):
        """cleanup() removes tmp_path only, not a parent left empty."""
        converter = make_converter(tmp_path, ConverterSaildrones, "split", 20)
        converter.tmp_path = tmp_path / "only_tmp_here" / "tmp"
        converter.split_files(input_files(converter))
        converter.cleanup()
        assert not converter.tmp_path.exists()
        assert converter.tmp_path.parent.is_dir()
