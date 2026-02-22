"""
Tests for DB-API date functions.
"""

import pytest

# Check if Cython module is available
try:
    from apymssql import _tds
    CYTHON_AVAILABLE = True
except ImportError:
    CYTHON_AVAILABLE = False


requires_cython = pytest.mark.skipif(
    not CYTHON_AVAILABLE,
    reason="Requires compiled Cython module (FreeTDS)"
)


class TestDateFunctions:
    """Test DB-API date functions."""

    @requires_cython
    def test_date_from_ticks(self):
        import apymssql
        import datetime
        date = apymssql.DateFromTicks(0)
        assert isinstance(date, datetime.date)

    @requires_cython
    def test_time_from_ticks(self):
        import apymssql
        import datetime
        time = apymssql.TimeFromTicks(0)
        assert isinstance(time, datetime.time)

    @requires_cython
    def test_timestamp_from_ticks(self):
        import apymssql
        import datetime
        ts = apymssql.TimestampFromTicks(0)
        assert isinstance(ts, datetime.datetime)

    @requires_cython
    def test_binary(self):
        import apymssql
        b = apymssql.Binary(b"test")
        assert b == b"test"
