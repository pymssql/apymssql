"""
apymssql - Async and sync DB-API driver for Microsoft SQL Server.

This module provides both synchronous (DB-API 2.0) and asynchronous
database connectivity to Microsoft SQL Server using FreeTDS.

Basic usage (sync):
    >>> import apymssql
    >>> conn = apymssql.connect("localhost", "sa", "password", "mydb")
    >>> cursor = conn.cursor()
    >>> cursor.execute("SELECT @@VERSION")
    >>> print(cursor.fetchone())
    >>> conn.close()

Basic usage (async):
    >>> import apymssql
    >>> async def main():
    ...     conn = await apymssql.async_connect("localhost", "sa", "password")
    ...     async with await conn.cursor() as cursor:
    ...         await cursor.execute("SELECT @@VERSION")
    ...         row = await cursor.fetchone()
    ...         print(row)
    ...     await conn.close()

Connection pool:
    >>> pool = apymssql.create_pool("localhost", "sa", "password", min_size=2)
    >>> async with pool.acquire() as conn:
    ...     # use connection
    ...     pass
    >>> await pool.close()
"""

from __future__ import annotations

__version__ = "1.0.0"
__author__ = "apymssql developers"

# DB-API module attributes
apilevel = "2.0"
threadsafety = 1
paramstyle = "pyformat"

# Import exceptions (DB-API compliant)
from apymssql.exceptions import (
    Warning,
    Error,
    InterfaceError,
    DatabaseError,
    DataError,
    OperationalError,
    IntegrityError,
    InternalError,
    ProgrammingError,
    NotSupportedError,
    TimeoutError,
    ConnectionError,
    ColumnsWithoutNamesError,
    MSSQLError,
)

# Import type objects
from apymssql.types import (
    STRING,
    BINARY,
    NUMBER,
    DATETIME,
    DECIMAL,
    DBType,
    TDSVersion,
    EncryptionLevel,
    NoParams,
    datetime2,
)

# Try to import the compiled Cython module
_tds_available = False
try:
    from apymssql import _tds
    _tds_available = True
except ImportError:
    pass

# Import sync API (conditionally)
if _tds_available:
    from apymssql.connection import (
        Connection,
        connect,
        Date,
        Time,
        Timestamp,
        DateFromTicks,
        TimeFromTicks,
        TimestampFromTicks,
        Binary,
        version_info,
    )
    from apymssql.cursor import Cursor

    # Import async API
    from apymssql.aconnection import (
        AsyncConnection,
        async_connect,
        create_pool,
    )
    from apymssql.acursor import AsyncCursor

    # Import pool
    from apymssql.pool import ConnectionPool
else:
    # Provide stubs when Cython module is not compiled
    Connection = None
    connect = None
    Cursor = None
    Date = None
    Time = None
    Timestamp = None
    DateFromTicks = None
    TimeFromTicks = None
    TimestampFromTicks = None
    Binary = None
    version_info = None
    AsyncConnection = None
    async_connect = None
    AsyncCursor = None
    create_pool = None
    ConnectionPool = None


# Convenience exports
__all__ = [
    # Version
    "__version__",

    # DB-API module attributes
    "apilevel",
    "threadsafety",
    "paramstyle",

    # Exceptions
    "Warning",
    "Error",
    "InterfaceError",
    "DatabaseError",
    "DataError",
    "OperationalError",
    "IntegrityError",
    "InternalError",
    "ProgrammingError",
    "NotSupportedError",
    "TimeoutError",
    "ConnectionError",
    "ColumnsWithoutNamesError",
    "MSSQLError",

    # Type objects
    "STRING",
    "BINARY",
    "NUMBER",
    "DATETIME",
    "DECIMAL",
    "DBType",
    "TDSVersion",
    "EncryptionLevel",
    "NoParams",
    "datetime2",

    # Sync API
    "connect",
    "Connection",
    "Cursor",
    "Date",
    "Time",
    "Timestamp",
    "DateFromTicks",
    "TimeFromTicks",
    "TimestampFromTicks",
    "Binary",
    "version_info",

    # Async API
    "async_connect",
    "AsyncConnection",
    "AsyncCursor",
    "create_pool",
    "ConnectionPool",
]


def set_login_timeout(timeout: int) -> None:
    """
    Set the default login timeout for new connections.

    Args:
        timeout: Timeout in seconds.
    """
    if _tds_available:
        from apymssql._tds import set_login_timeout as _set_login_timeout
        _set_login_timeout(timeout)


def set_query_timeout(timeout: int) -> None:
    """
    Set the default query timeout for new connections.

    Args:
        timeout: Timeout in seconds.
    """
    if _tds_available:
        from apymssql._tds import set_query_timeout as _set_query_timeout
        _set_query_timeout(timeout)


def get_dbversion() -> str:
    """Get the FreeTDS/db-lib version string."""
    if _tds_available:
        from apymssql._tds import get_dbversion as _get_dbversion
        return _get_dbversion()
    return "FreeTDS not available (Cython module not compiled)"
