"""
Synchronous Connection implementation for apymssql.
DB-API 2.0 compliant connection class.
"""

from __future__ import annotations

import datetime
import time
from typing import TYPE_CHECKING, Any, Callable

from apymssql._tds import (
    ENCRYPTION_DEFAULT,
    ENCRYPTION_OFF,
    ENCRYPTION_REQUEST,
    ENCRYPTION_REQUIRE,
    TDSConnection,
    TDS_7_4,
    get_dbversion,
    initialize,
    shutdown,
)
from apymssql.cursor import Cursor
from apymssql.exceptions import (
    DatabaseError,
    InterfaceError,
    OperationalError,
)
from apymssql.types import NoParams

if TYPE_CHECKING:
    pass


# DB-API module globals
apilevel = "2.0"
threadsafety = 1
paramstyle = "pyformat"


class Connection:
    """
    DB-API 2.0 compliant connection to Microsoft SQL Server.
    
    This class provides synchronous database access.
    
    Example:
        >>> import apymssql
        >>> conn = apymssql.connect(server="localhost", user="sa", password="secret")
        >>> cursor = conn.cursor()
        >>> cursor.execute("SELECT @@VERSION")
        >>> print(cursor.fetchone())
    """
    
    def __init__(
        self,
        server: str = "localhost",
        port: int = 1433,
        user: str | None = None,
        password: str | None = None,
        database: str = "",
        charset: str = "UTF-8",
        appname: str | None = None,
        timeout: int = 0,
        login_timeout: int = 60,
        autocommit: bool = False,
        tds_version: str | None = None,
        encryption: str | None = None,
        read_only: bool = False,
        as_dict: bool = False,
        arraysize: int = 1,
    ) -> None:
        """
        Create a new connection to SQL Server.
        
        Args:
            server: Server hostname or IP address.
            port: TCP port number (default: 1433).
            user: Username for authentication.
            password: Password for authentication.
            database: Initial database name.
            charset: Character set (default: UTF-8).
            appname: Application name for SQL Server.
            timeout: Query timeout in seconds (0 = no timeout).
            login_timeout: Login timeout in seconds.
            autocommit: Enable autocommit mode.
            tds_version: TDS protocol version ("7.0", "7.1", "7.2", "7.3", "7.4").
            encryption: Encryption level ("off", "request", "require").
            read_only: Connect with read-only intent.
            as_dict: Default for cursor.as_dict.
            arraysize: Default for cursor.arraysize.
        """
        self._server = server
        self._port = port
        self._database = database
        self._autocommit = autocommit
        self._as_dict = as_dict
        self._arraysize = arraysize
        self._timeout = timeout
        self._tds_conn: TDSConnection | None = None
        
        # Map TDS version string to constant
        tds_ver_map = {
            "4.2": 4,
            "5.0": 6,
            "7.0": 8,
            "7.1": 9,
            "7.2": 10,
            "7.3": 11,
            "7.4": 12,
        }
        tds_ver = tds_ver_map.get(tds_version) if tds_version else TDS_7_4
        
        # Map encryption string to constant
        enc_map = {
            None: None,
            "default": ENCRYPTION_DEFAULT,
            "off": ENCRYPTION_OFF,
            "request": ENCRYPTION_REQUEST,
            "require": ENCRYPTION_REQUIRE,
        }
        enc = enc_map.get(encryption)
        
        try:
            self._tds_conn = TDSConnection(
                server=server,
                port=port,
                user=user,
                password=password,
                database=database,
                charset=charset,
                appname=appname,
                login_timeout=login_timeout,
                tds_version=tds_ver,
                encryption=enc,
                read_only=read_only,
            )
            
            if timeout > 0:
                self._tds_conn.set_query_timeout(timeout)
            
            # Start transaction if not autocommit
            if not autocommit:
                self._execute_sql("BEGIN TRAN")
        
        except Exception as e:
            if isinstance(e, (InterfaceError, OperationalError)):
                raise
            raise OperationalError(f"Failed to connect: {e}")
    
    def _execute_sql(self, sql: str) -> None:
        """Execute SQL statement internally."""
        if self._tds_conn is None:
            raise InterfaceError("Connection is closed")
        self._tds_conn.execute_sql(sql.encode('utf-8'))
    
    @property
    def connected(self) -> bool:
        """Check if connection is open."""
        return self._tds_conn is not None and self._tds_conn.connected
    
    @property
    def autocommit_state(self) -> bool:
        """Get autocommit state."""
        return self._autocommit
    
    @property
    def as_dict(self) -> bool:
        """Get default as_dict for cursors."""
        return self._as_dict
    
    @as_dict.setter
    def as_dict(self, value: bool) -> None:
        self._as_dict = value
    
    @property
    def arraysize(self) -> int:
        """Get default arraysize for cursors."""
        return self._arraysize
    
    @arraysize.setter
    def arraysize(self, value: int) -> None:
        if value < 0:
            raise ValueError("arraysize must be >= 0")
        self._arraysize = value
    
    @property
    def tds_version(self) -> tuple[int, int] | None:
        """Get TDS protocol version."""
        if self._tds_conn is None:
            return None
        return self._tds_conn.tds_version
    
    @property
    def identity(self) -> int | None:
        """Get last inserted identity value."""
        if self._tds_conn is None:
            return None
        
        cursor = self.cursor()
        cursor.execute("SELECT SCOPE_IDENTITY()")
        row = cursor.fetchone()
        cursor.close()
        
        if row and row[0] is not None:
            return int(row[0])
        return None
    
    def cursor(
        self,
        as_dict: bool | None = None,
        arraysize: int | None = None,
    ) -> Cursor:
        """
        Create a new cursor.
        
        Args:
            as_dict: Return rows as dictionaries (default: connection default).
            arraysize: Default fetch size (default: connection default).
            
        Returns:
            New Cursor instance.
        """
        if self._tds_conn is None:
            raise InterfaceError("Connection is closed")
        
        if as_dict is None:
            as_dict = self._as_dict
        if arraysize is None:
            arraysize = self._arraysize
        
        return Cursor(self, as_dict, arraysize)
    
    def commit(self) -> None:
        """Commit the current transaction."""
        if self._autocommit:
            return
        
        try:
            self._execute_sql("COMMIT TRAN")
            self._execute_sql("BEGIN TRAN")
        except Exception as e:
            raise OperationalError(f"Failed to commit: {e}")
    
    def rollback(self) -> None:
        """Rollback the current transaction."""
        if self._autocommit:
            return
        
        try:
            self._execute_sql("ROLLBACK TRAN")
            self._execute_sql("BEGIN TRAN")
        except Exception as e:
            # Ignore "no corresponding BEGIN TRANSACTION" errors
            if "no corresponding BEGIN TRANSACTION" not in str(e):
                raise OperationalError(f"Failed to rollback: {e}")
    
    def close(self) -> None:
        """Close the connection."""
        if self._tds_conn is not None:
            # Rollback any pending transaction
            if not self._autocommit:
                try:
                    self._execute_sql("ROLLBACK TRAN")
                except Exception:
                    pass
            
            self._tds_conn.close()
            self._tds_conn = None
    
    def autocommit(self, status: bool) -> None:
        """
        Enable or disable autocommit mode.
        
        Args:
            status: True to enable autocommit, False to disable.
        """
        if status == self._autocommit:
            return
        
        if status:
            # Switching to autocommit: rollback current transaction
            self._execute_sql("ROLLBACK TRAN")
        else:
            # Switching from autocommit: start new transaction
            self._execute_sql("BEGIN TRAN")
        
        self._autocommit = status
    
    def bulk_copy(
        self,
        table_name: str,
        rows: list[tuple],
        column_ids: list[int] | None = None,
        batch_size: int = 1000,
        tablock: bool = False,
        check_constraints: bool = False,
        fire_triggers: bool = False,
    ) -> int:
        """
        Bulk copy rows to a table.
        
        Args:
            table_name: Target table name.
            rows: Rows to insert.
            column_ids: Column IDs to insert into.
            batch_size: Batch size for commits.
            tablock: Use table lock.
            check_constraints: Check constraints during insert.
            fire_triggers: Fire triggers during insert.
            
        Returns:
            Number of rows inserted.
        """
        # Simplified implementation using INSERT statements
        # Full BCP implementation would use bcp_* functions
        cursor = self.cursor()
        rows_inserted = 0
        
        # Build INSERT statement
        if column_ids:
            col_names = ", ".join(f"[{i}]" for i in column_ids)
        else:
            col_names = ""
        
        for row in rows:
            values = ", ".join(
                self._format_value(v) for v in row
            )
            if col_names:
                sql = f"INSERT INTO {table_name} ({col_names}) VALUES ({values})"
            else:
                sql = f"INSERT INTO {table_name} VALUES ({values})"
            
            cursor.execute(sql)
            rows_inserted += 1
            
            if rows_inserted % batch_size == 0:
                self.commit()
        
        cursor.close()
        return rows_inserted
    
    def _format_value(self, value: Any) -> str:
        """Format a value for SQL INSERT."""
        if value is None:
            return "NULL"
        if isinstance(value, bool):
            return "1" if value else "0"
        if isinstance(value, (int, float)):
            return str(value)
        if isinstance(value, str):
            escaped = value.replace("'", "''")
            return f"'{escaped}'"
        if isinstance(value, bytes):
            return f"0x{value.hex()}"
        if isinstance(value, datetime.datetime):
            return f"'{value.isoformat()}'"
        if isinstance(value, datetime.date):
            return f"'{value.isoformat()}'"
        
        escaped = str(value).replace("'", "''")
        return f"'{escaped}'"
    
    def __enter__(self) -> Connection:
        """Context manager entry."""
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        """Context manager exit."""
        if exc_type is None:
            self.commit()
        else:
            self.rollback()
        self.close()
    
    def __del__(self) -> None:
        """Destructor."""
        self.close()


# DB-API constructor
def connect(
    server: str = "localhost",
    user: str | None = None,
    password: str | None = None,
    database: str = "",
    timeout: int = 0,
    login_timeout: int = 60,
    charset: str = "UTF-8",
    as_dict: bool = False,
    appname: str | None = None,
    port: int = 1433,
    encryption: str | None = None,
    read_only: bool = False,
    autocommit: bool = False,
    tds_version: str | None = None,
    arraysize: int = 1,
    **kwargs: Any,
) -> Connection:
    """
    Create a connection to SQL Server.
    
    This is the main entry point for apymssql, following DB-API 2.0.
    
    Args:
        server: Server hostname or IP address.
        user: Username for authentication.
        password: Password for authentication.
        database: Initial database name.
        timeout: Query timeout in seconds (0 = no timeout).
        login_timeout: Login timeout in seconds.
        charset: Character set (default: UTF-8).
        as_dict: Return rows as dictionaries by default.
        appname: Application name for SQL Server.
        port: TCP port number (default: 1433).
        encryption: Encryption level ("off", "request", "require").
        read_only: Connect with read-only intent.
        autocommit: Enable autocommit mode.
        tds_version: TDS protocol version.
        arraysize: Default fetch size.
        **kwargs: Additional arguments (ignored).
        
    Returns:
        Connection object.
        
    Example:
        >>> import apymssql
        >>> conn = apymssql.connect("localhost", "sa", "password", "mydb")
        >>> cursor = conn.cursor()
        >>> cursor.execute("SELECT 1")
        >>> print(cursor.fetchone())
        (1,)
    """
    return Connection(
        server=server,
        port=port,
        user=user,
        password=password,
        database=database,
        charset=charset,
        appname=appname,
        timeout=timeout,
        login_timeout=login_timeout,
        autocommit=autocommit,
        tds_version=tds_version,
        encryption=encryption,
        read_only=read_only,
        as_dict=as_dict,
        arraysize=arraysize,
    )


# DB-API type constructors
Date = datetime.date
Time = datetime.time
Timestamp = datetime.datetime


def DateFromTicks(ticks: int) -> datetime.date:
    """Construct date from Unix timestamp."""
    return datetime.date.fromtimestamp(ticks)


def TimeFromTicks(ticks: int) -> datetime.time:
    """Construct time from Unix timestamp."""
    return datetime.time.fromtimestamp(ticks)


def TimestampFromTicks(ticks: int) -> datetime.datetime:
    """Construct datetime from Unix timestamp."""
    return datetime.datetime.fromtimestamp(ticks)


def Binary(value: bytes) -> bytes:
    """Construct binary object."""
    return value


# Version info
def version_info() -> str:
    """Get version information."""
    import sys
    import platform
    
    return (
        f"apymssql version: 1.0.0\n"
        f"Python: {sys.version}\n"
        f"Platform: {platform.platform()}\n"
        f"db-lib: {get_dbversion()}"
    )
