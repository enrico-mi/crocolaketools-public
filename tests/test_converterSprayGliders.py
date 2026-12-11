#!/usr/bin/env python3

## @file test_converterSprayGliders.py
#
# Tests for splitting Spray files (ConverterNetCDF.split_files) on a synthetic
# file with an all-NaT chunk and on a file with UTF-8 bytes in an ASCII
# attribute, for read_to_df on the old and the product 4.0 layouts, for
# DATE_UPDATE, and for the client restart in scripts/spray2parquet.py.
#
##########################################################################
from unittest.mock import MagicMock, patch

import dask
import h5py
import numpy as np
import pandas as pd
import pyarrow as pa
import pytest
import xarray as xr

from crocolaketools.converter.converterNetCDF import repair_str_attrs
from crocolaketools.converter.converterSprayGliders import ConverterSprayGliders
import scripts.spray2parquet as s2p

##########################################################################

TIME_ATTRS = {
    "calendar": "gregorian",
    "standard_name": "time",
    "units": "seconds since 1970-01-01T00:00:00Z",
}
#: global attribute date_created of the synthetic files; DATE_UPDATE
DATE_CREATED = "2026-11-04T18:18:45Z"
N_PROFILE = 6
CHUNK_PROFILE = 2
# profiles 2 and 3 form chunk 1 and have no time
NAT_PROFILES = [2, 3]


def write_synthetic_spray(path, date_created=DATE_CREATED):
    """Write a small Spray-like Level-3 file. With chunk_profile=2, chunk 1
    (profiles 2-3) has time and time_uv all missing."""
    t0 = 1.6e9
    time = t0 + 3600.0 * np.arange(N_PROFILE)
    time_uv = time - 1800.0
    time[NAT_PROFILES] = np.nan
    time_uv[NAT_PROFILES] = np.nan

    rng = np.random.default_rng(0)
    ds = xr.Dataset(
        data_vars={
            "temp": (("depth", "profile"), rng.normal(15, 1, (2, N_PROFILE))),
            "sal": (("depth", "profile"), rng.normal(35, 0.1, (2, N_PROFILE))),
            "mission": ("profile", np.array([0, 0, 0, 1, 1, 1], dtype="int32")),
            "mission_name": ("trajectory", np.array([b"m0", b"m1"], dtype="S8")),
        },
        coords={
            "depth": ("depth", [10.0, 20.0]),
            "profile": ("profile", np.arange(N_PROFILE, dtype="int32")),
            "lat": ("profile", np.linspace(25, 26, N_PROFILE)),
            "lon": ("profile", np.linspace(-90, -89, N_PROFILE)),
            "time": ("profile", time, TIME_ATTRS),
            "time_uv": ("profile", time_uv, TIME_ATTRS),
        },
        attrs={"title": "synthetic Spray", "date_created": date_created},
    )
    encoding = {
        v: {"_FillValue": np.nan}
        for v in ("time", "time_uv", "lat", "lon", "temp", "sal")
    }
    ds.to_netcdf(path, engine="netcdf4", encoding=encoding)


def make_converter(input_dir, tmp_dir, split_size=CHUNK_PROFILE):
    """Real ConverterSprayGliders (tests/config/datasets.yaml) pointed at
    input_dir and tmp_dir, splitting files into pieces of split_size
    profiles."""
    converter = ConverterSprayGliders(db_type="phy")
    converter.input_path = input_dir
    converter.tmp_path = tmp_dir
    converter.split_size = split_size
    return converter


@pytest.fixture
def spray_dirs(tmp_path):
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    write_synthetic_spray(input_dir / "Synth.nc")
    return input_dir, tmp_path / "tmp_spray"


##########################################################################


class TestSplitAllNaT:

    def test_source_has_all_nat_chunk(self, spray_dirs):
        input_dir, _ = spray_dirs
        with xr.open_dataset(input_dir / "Synth.nc") as ds:
            chunk = ds.isel(profile=slice(2, 4))
            assert chunk["time"].isnull().all()
            assert chunk["time_uv"].isnull().all()
            assert np.issubdtype(chunk["time"].dtype, np.datetime64)

    def test_split_writes_all_nat_chunk(self, spray_dirs):
        input_dir, tmp_dir = spray_dirs
        converter = make_converter(input_dir, tmp_dir)

        converter.split_files(["Synth.nc"])

        chunk_files = sorted(p.name for p in tmp_dir.iterdir())
        assert chunk_files == [f"Synth_chunk_{j}.nc" for j in range(3)]

        # read back as read_to_df does (default decoding) and compare with
        # the source opened normally
        with xr.open_dataset(input_dir / "Synth.nc", engine="h5netcdf") as src:
            for j in range(3):
                expected = src.isel(
                    profile=slice(CHUNK_PROFILE * j, CHUNK_PROFILE * (j + 1))
                ).load()
                with xr.open_dataset(
                    tmp_dir / f"Synth_chunk_{j}.nc", engine="h5netcdf"
                ) as got:
                    xr.testing.assert_identical(got.load(), expected)
                    for v in ("time", "time_uv"):
                        assert np.issubdtype(got[v].dtype, np.datetime64)
                        assert got[v].encoding["units"] == TIME_ATTRS["units"]


##########################################################################


REFERENCES = "Circulation\u2014autonomous"


def write_utf8_in_ascii_attr(path):
    """Write the synthetic file and set its global attribute 'references'
    as a fixed-length ASCII HDF5 string holding UTF-8 bytes, as in NASCar.nc."""
    write_synthetic_spray(path)
    raw = REFERENCES.encode("utf-8")
    with h5py.File(path, "a") as f:
        f.attrs.create(
            "references", np.bytes_(raw), dtype=h5py.string_dtype("ascii", len(raw))
        )


class TestUtf8InAsciiAttr:

    def test_h5netcdf_reads_surrogates(self, spray_dirs):
        """Precondition: without the repair the attribute has surrogates."""
        input_dir, _ = spray_dirs
        write_utf8_in_ascii_attr(input_dir / "Synth.nc")
        with xr.open_dataset(input_dir / "Synth.nc", engine="h5netcdf") as ds:
            assert ds.attrs["references"] == "Circulation\udce2\udc80\udc94autonomous"

    def test_split_repairs_attribute(self, spray_dirs):
        input_dir, tmp_dir = spray_dirs
        write_utf8_in_ascii_attr(input_dir / "Synth.nc")
        converter = make_converter(input_dir, tmp_dir)

        converter.split_files(["Synth.nc"])

        for j in range(3):
            with xr.open_dataset(
                tmp_dir / f"Synth_chunk_{j}.nc", engine="h5netcdf"
            ) as got:
                assert got.attrs["references"] == REFERENCES
                assert got.attrs["title"] == "synthetic Spray"

    def test_repair_str_attrs(self):
        ds = xr.Dataset(
            {"t": ("x", [1.0], {"comment": "bad \udcff", "units": "degC", "n": 1})},
            attrs={
                "references": "Circulation\udce2\udc80\udc94autonomous",
                "title": "ok",
            },
        )
        assert repair_str_attrs(ds) == [(None, "references"), ("t", "comment")]
        assert ds.attrs == {"references": REFERENCES, "title": "ok"}
        assert ds["t"].attrs == {"comment": "bad \ufffd", "units": "degC", "n": 1}


##########################################################################

MISSION_NAMES = ["m0", "m1"]
MISSION_OF_PROFILE = [0, 0, 0, 1, 1, 1]


def write_synthetic_spray_v4(path):
    """Write a small Spray file in the product 4.0 layout (FLEAT.nc, OKMC.nc
    on the server since 2026-11-04), with the same data as
    write_synthetic_spray."""
    with xr.open_dataset(path.parent / "Old.nc") as old:
        old = old.load()
    ds = xr.Dataset(
        data_vars={
            "temp": (("profile", "depth"), old["temp"].values.T),
            "sal": (("profile", "depth"), old["sal"].values.T),
            "mission_name": ("trajectory_num", np.array(MISSION_NAMES, dtype="<U8")),
            "mission_name_profile": (
                "profile",
                np.array([MISSION_NAMES[i] for i in MISSION_OF_PROFILE], dtype=object),
            ),
            "trajectory_num_profile": (
                "profile",
                np.array(MISSION_OF_PROFILE, dtype="int32"),
            ),
        },
        coords={
            "depth": ("depth", old["depth"].values),
            "profile": ("profile", old["profile"].values),
            "latitude": ("profile", old["lat"].values),
            "longitude": ("profile", old["lon"].values),
            "time": ("profile", old["time"].values, old["time"].attrs),
            "time_uv": ("profile", old["time_uv"].values, old["time_uv"].attrs),
        },
        attrs=old.attrs,
    )
    encoding = {
        v: {"_FillValue": np.nan} for v in ("latitude", "longitude", "temp", "sal")
    }
    for v in ("time", "time_uv"):
        encoding[v] = {"units": TIME_ATTRS["units"], "calendar": TIME_ATTRS["calendar"]}
    ds.to_netcdf(path, engine="netcdf4", encoding=encoding)


@pytest.fixture
def layout_dirs(tmp_path):
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    write_synthetic_spray(input_dir / "Old.nc")
    write_synthetic_spray_v4(input_dir / "New.nc")
    return input_dir, tmp_path / "tmp_spray"


def read_and_process(converter, fname):
    """Split fname into one piece (read in place), read and process it"""
    [piece] = converter.split_files([fname])
    with dask.config.set(scheduler="synchronous"):
        df, invars = converter.read_to_df(piece).compute()
    return df, invars, converter.process_df(df, invars)


class TestReadLayouts:

    @pytest.fixture
    def results(self, layout_dirs):
        input_dir, tmp_dir = layout_dirs
        converter = make_converter(input_dir, tmp_dir, split_size=N_PROFILE)
        return {
            name: read_and_process(converter, f"{name}.nc") for name in ("Old", "New")
        }

    @pytest.mark.parametrize("name", ["Old", "New"])
    def test_read_to_df(self, results, name):
        df, invars, _ = results[name]
        assert {"lat", "lon", "mission"} <= set(invars)
        assert "mission_name" not in invars
        missions = df["mission"].groupby(level="profile").first()
        assert missions.tolist() == [MISSION_NAMES[i] for i in MISSION_OF_PROFILE]
        assert all(isinstance(m, str) for m in df["mission"])

    def test_same_invars(self, results):
        assert sorted(results["Old"][1]) == sorted(results["New"][1])

    def test_process_df_same_output(self, results):
        old = results["Old"][2]
        new = results["New"][2]
        assert {"LATITUDE", "LONGITUDE", "PLATFORM_NUMBER"} <= set(new.columns)
        key = ["CYCLE_NUMBER", "DEPTH"]
        pd.testing.assert_frame_equal(
            old.sort_values(key).reset_index(drop=True),
            new.sort_values(key).reset_index(drop=True),
        )
        expected = [MISSION_NAMES[i] for i in MISSION_OF_PROFILE]
        got = new.groupby("CYCLE_NUMBER")["PLATFORM_NUMBER"].first()
        assert got.tolist() == expected

    @pytest.mark.parametrize("name", ["Old", "New"])
    def test_date_update_is_date_created(self, results, name):
        out = results[name][2]
        assert len(out) > 0
        assert out["DATE_UPDATE"].dtype == pd.ArrowDtype(pa.timestamp("ns"))
        # NA == ts is NA, which .all() skips: check for nulls first
        assert out["DATE_UPDATE"].notna().all()
        assert (out["DATE_UPDATE"] == pd.Timestamp("2026-11-04T18:18:45")).all()


class TestDateUpdateOffset:

    def test_offset_converted_to_utc(self, tmp_path):
        # date_created with a UTC offset: DATE_UPDATE is the UTC time, not
        # the local time with the offset dropped
        input_dir = tmp_path / "input"
        input_dir.mkdir()
        write_synthetic_spray(
            input_dir / "Offset.nc", date_created="2026-11-04T10:18:45-08:00"
        )
        converter = make_converter(input_dir, tmp_path / "tmp_spray", N_PROFILE)
        _, _, out = read_and_process(converter, "Offset.nc")
        assert len(out) > 0
        assert out["DATE_UPDATE"].notna().all()
        assert (out["DATE_UPDATE"] == pd.Timestamp("2026-11-04T18:18:45")).all()


##########################################################################


class TestConvertDbTypeClient:
    """scripts/spray2parquet.py _convert_db_type restarts the dask client
    between splitting and converting, and returns the new client."""

    def test_between_restarts_client(self, spray_dirs):
        input_dir, tmp_dir = spray_dirs
        converter = make_converter(input_dir, tmp_dir)
        converter.convert = MagicMock(side_effect=lambda between: between())
        old_client = MagicMock()
        with (
            patch.object(s2p, "ConverterSprayGliders", return_value=converter),
            patch.object(s2p, "Client") as client_cls,
        ):
            client = s2p._convert_db_type(
                "PHY", old_client, None, None, None, use_config_file=True
            )

        converter.convert.assert_called_once()
        old_client.shutdown.assert_called_once()
        assert client is client_cls.return_value


##########################################################################

if __name__ == "__main__":
    pytest.main([__file__, "-v"])
