"""
Tests for apymssql.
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


class TestExceptions:
    """Test exception hierarchy."""

    def test_warning_is_exception(self):
        from apymssql import Warning
        assert issubclass(Warning, Exception)

    def test_error_is_exception(self):
        from apymssql import Error
        assert issubclass(Error, Exception)

    def test_database_error_hierarchy(self):
        from apymssql import (
            DatabaseError, DataError, IntegrityError,
            InternalError, OperationalError, ProgrammingError, NotSupportedError,
            Error
        )
        assert issubclass(DatabaseError, Error)
        assert issubclass(DataError, DatabaseError)
        assert issubclass(IntegrityError, DatabaseError)
        assert issubclass(InternalError, DatabaseError)
        assert issubclass(OperationalError, DatabaseError)
        assert issubclass(ProgrammingError, DatabaseError)
        assert issubclass(NotSupportedError, DatabaseError)

    def test_interface_error(self):
        from apymssql import InterfaceError, Error
        assert issubclass(InterfaceError, Error)

    def test_mssql_error(self):
        from apymssql import MSSQLError
        err = MSSQLError(
            number=102,
            severity=15,
            state=1,
            line=1,
            message="Syntax error",
        )
        assert err.number == 102
        assert err.severity == 15
        assert "102" in str(err)


class TestTypes:
    """Test type objects."""

    def test_db_api_types(self):
        from apymssql import STRING, BINARY, NUMBER, DATETIME, DECIMAL
        assert STRING == 1
        assert BINARY == 2
        assert NUMBER == 3
        assert DATETIME == 4
        assert DECIMAL == 5

    def test_db_type_enum(self):
        from apymssql import DBType
        assert DBType.VARCHAR == 39
        assert DBType.INT == 56
        assert DBType.DATETIME2 == 42

    def test_tds_version_enum(self):
        from apymssql import TDSVersion
        assert TDSVersion.V7_4 == 12

    def test_no_params_singleton(self):
        from apymssql import NoParams
        assert NoParams is not None


class TestDBAPIAttributes:
    """Test DB-API 2.0 module attributes."""

    def test_apilevel(self):
        import apymssql
        assert apymssql.apilevel == "2.0"

    def test_threadsafety(self):
        import apymssql
        assert apymssql.threadsafety == 1

    def test_paramstyle(self):
        import apymssql
        assert apymssql.paramstyle == "pyformat"

    def test_version(self):
        import apymssql
        assert hasattr(apymssql, "__version__")
        assert apymssql.__version__ == "1.0.0"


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


class TestCursorFormatting:
    """Test cursor parameter formatting."""

    @requires_cython
    def test_format_param_none(self):
        from apymssql.cursor import Cursor
        from apymssql.connection import Connection

        # Create mock connection
        class MockConnection:
            _tds_conn = None
            connected = True

        cursor = Cursor(MockConnection())
        assert cursor._format_param(None) == "NULL"

    @requires_cython
    def test_format_param_bool(self):
        from apymssql.cursor import Cursor

        class MockConnection:
            _tds_conn = None
            connected = True

        cursor = Cursor(MockConnection())
        assert cursor._format_param(True) == "1"
        assert cursor._format_param(False) == "0"

    @requires_cython
    def test_format_param_int(self):
        from apymssql.cursor import Cursor

        class MockConnection:
            _tds_conn = None
            connected = True

        cursor = Cursor(MockConnection())
        assert cursor._format_param(42) == "42"
        assert cursor._format_param(-123) == "-123"

    @requires_cython
    def test_format_param_float(self):
        from apymssql.cursor import Cursor

        class MockConnection:
            _tds_conn = None
            connected = True

        cursor = Cursor(MockConnection())
        assert cursor._format_param(3.14) == "3.14"

    @requires_cython
    def test_format_param_str(self):
        from apymssql.cursor import Cursor

        class MockConnection:
            _tds_conn = None
            connected = True

        cursor = Cursor(MockConnection())
        assert cursor._format_param("hello") == "'hello'"
        assert cursor._format_param("it's") == "'it''s'"  # Escaped quote

    @requires_cython
    def test_format_param_bytes(self):
        from apymssql.cursor import Cursor

        class MockConnection:
            _tds_conn = None
            connected = True

        cursor = Cursor(MockConnection())
        result = cursor._format_param(b"\x00\x01\x02")
        assert result.startswith("0x")

    @requires_cython
    def test_format_query_no_params(self):
        from apymssql.cursor import Cursor
        from apymssql.types import NoParams

        class MockConnection:
            _tds_conn = None
            connected = True

        cursor = Cursor(MockConnection())
        result = cursor._format_query("SELECT 1", NoParams)
        assert result == b"SELECT 1"

    @requires_cython
    def test_format_query_positional_params(self):
        from apymssql.cursor import Cursor

        class MockConnection:
            _tds_conn = None
            connected = True

        cursor = Cursor(MockConnection())
        result = cursor._format_query("SELECT * FROM users WHERE id = %s", (42,))
        assert result == b"SELECT * FROM users WHERE id = 42"

    @requires_cython
    def test_format_query_named_params(self):
        from apymssql.cursor import Cursor

        class MockConnection:
            _tds_conn = None
            connected = True

        cursor = Cursor(MockConnection())
        result = cursor._format_query(
            "SELECT * FROM users WHERE name = %(name)s",
            {"name": "Alice"}
        )
        assert result == b"SELECT * FROM users WHERE name = 'Alice'"


class TestAsyncCursorFormatting:
    """Test async cursor parameter formatting."""

    @requires_cython
    def test_format_param_none(self):
        from apymssql.acursor import AsyncCursor

        class MockConnection:
            pass

        cursor = AsyncCursor(MockConnection())
        assert cursor._format_param(None) == "NULL"

    @requires_cython
    def test_format_param_str(self):
        from apymssql.acursor import AsyncCursor

        class MockConnection:
            pass

        cursor = AsyncCursor(MockConnection())
        assert cursor._format_param("hello") == "'hello'"


class TestConnectionPool:
    """Test connection pool."""

    @requires_cython
    @pytest.mark.asyncio
    async def test_pool_creation(self):
        from apymssql.pool import ConnectionPool

        pool = ConnectionPool(
            server="localhost",
            user="test",
            password="test",
            min_size=1,
            max_size=5,
        )

        assert pool._min_size == 1
        assert pool._max_size == 5
        assert pool.size == 0
        assert not pool.closed

    @requires_cython
    @pytest.mark.asyncio
    async def test_pool_context_manager(self):
        from apymssql.pool import ConnectionPool

        pool = ConnectionPool(
            server="localhost",
            user="test",
            password="test",
            min_size=0,
            max_size=1,
        )

        # Pool should work as context manager
        assert not pool.closed


class TestImports:
    """Test that all expected exports are available."""

    def test_sync_imports(self):
        import apymssql

        # Connection and cursor
        assert hasattr(apymssql, "Connection")
        assert hasattr(apymssql, "Cursor")
        assert hasattr(apymssql, "connect")

    def test_async_imports(self):
        import apymssql

        assert hasattr(apymssql, "AsyncConnection")
        assert hasattr(apymssql, "AsyncCursor")
        assert hasattr(apymssql, "async_connect")
        assert hasattr(apymssql, "create_pool")
        assert hasattr(apymssql, "ConnectionPool")

    def test_exception_imports(self):
        import apymssql

        for exc_name in [
            "Warning", "Error", "InterfaceError", "DatabaseError",
            "DataError", "OperationalError", "IntegrityError",
            "InternalError", "ProgrammingError", "NotSupportedError"
        ]:
            assert hasattr(apymssql, exc_name)
