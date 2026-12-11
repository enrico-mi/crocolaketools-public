"""A converter that cannot get the file lock within LOCK_TIMEOUT raises
instead of skipping the file silently."""

import threading

import pytest

from crocolaketools.converter import converter as conv


@pytest.fixture
def short_timeout(monkeypatch):
    monkeypatch.setattr(conv, "LOCK_TIMEOUT", 0.1)


def test_hold_lock_raises_when_lock_is_busy(short_timeout):
    lock = threading.Lock()
    lock.acquire()
    with pytest.raises(TimeoutError, match="f.nc was skipped"):
        with conv.hold_lock(lock, "f.nc"):
            pytest.fail("body must not run without the lock")


def test_hold_lock_releases_after_use(short_timeout):
    lock = threading.Lock()
    with conv.hold_lock(lock, "f.nc"):
        assert lock.locked()
    assert not lock.locked()


def test_hold_lock_releases_on_error(short_timeout):
    lock = threading.Lock()
    with pytest.raises(RuntimeError):
        with conv.hold_lock(lock, "f.nc"):
            raise RuntimeError
    assert not lock.locked()


def test_hold_lock_without_lock():
    with conv.hold_lock(None, "f.nc"):
        pass


def test_open_nc_raises_when_lock_is_busy(short_timeout, tmp_path):
    reader = conv.Converter.__new__(conv.Converter)
    reader.db, reader.input_path = "TEST", tmp_path
    lock = threading.Lock()
    lock.acquire()
    with pytest.raises(TimeoutError, match="f.nc was skipped"):
        with reader.open_nc("f.nc", lock):
            pass
