"""
Asynchronous Connection implementation for apymssql.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any

from apymssql._tds import (
    ENCRYPTION_DEFAULT,
    ENCRYPTION_OFF,
    ENCRYPTION_REQUEST,
    ENCRYPTION_REQUIRE,
    TDSConnection,
    TDS_7_4,
    get_dbversion,
    initialize,
)
from apymssql.acursor import AsyncCursor
from apymssql.exceptions import InterfaceError, OperationalError

if TYPE_CHECKING:
    from apymssql.pool import ConnectionPool


class AsyncConnection:
    """
    Asynchronous connection to Microsoft SQL Server.

    This class provides async/await database access.

    Example:
        >>> import apymssql
        >>> async def main():
        ...     async with await apymssql.async_connect("localhost", "sa", "pwd") as conn:
        ...         async with conn.cursor() as cursor:
        ...             await cursor.execute("SELECT @@VERSION")
        ...             row = await cursor.fetchone()
        ...             print(row)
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
        """Initialize connection parameters."""
        self._server = server
        self._port = port
        self._user = user
        self._password = password
        self._database = database
        self._charset = charset
        self._appname = appname
        self._timeout = timeout
        self._login_timeout = login_timeout
        self._autocommit = autocommit
        self._read_only = read_only
        self._as_dict = as_dict
        self._arraysize = arraysize

        # Map TDS version
        tds_ver_map = {
            "4.2": 4, "5.0": 6,
            "7.0": 8, "7.1": 9, "7.2": 10, "7.3": 11, "7.4": 12,
        }
        self._tds_version = tds_ver_map.get(tds_version) if tds_version else TDS_7_4

        # Map encryption
        enc_map = {
            None: None,
            "default": ENCRYPTION_DEFAULT,
            "off": ENCRYPTION_OFF,
            "request": ENCRYPTION_REQUEST,
            "require": ENCRYPTION_REQUIRE,
        }
        self._encryption = enc_map.get(encryption)

        self._tds_conn: TDSConnection | None = None
        self._connected = False
        self._lock = asyncio.Lock()

    async def _get_tds_connection(self) -> TDSConnection:
        """Get or create TDS connection."""
        async with self._lock:
            if self._tds_conn is None or not self._tds_conn.connected:
                await self._connect()
            return self._tds_conn

    async def _connect(self) -> None:
        """Establish connection to SQL Server."""
        try:
            # Run blocking connect in thread pool
            loop = asyncio.get_running_loop()

            self._tds_conn = await loop.run_in_executor(
                None,
                self._create_tds_connection,
            )

            self._connected = True

        except Exception as e:
            self._connected = False
            if isinstance(e, (InterfaceError, OperationalError)):
                raise
            raise OperationalError(f"Failed to connect: {e}")

    def _create_tds_connection(self) -> TDSConnection:
        """Create TDS connection (blocking, run in executor)."""
        tds = TDSConnection(
            server=self._server,
            port=self._port,
            user=self._user,
            password=self._password,
            database=self._database,
            charset=self._charset,
            appname=self._appname,
            login_timeout=self._login_timeout,
            tds_version=self._tds_version,
            encryption=self._encryption,
            read_only=self._read_only,
        )

        if self._timeout > 0:
            tds.set_query_timeout(self._timeout)

        # Start transaction if not autocommit
        if not self._autocommit:
            tds.execute_sql(b"BEGIN TRAN")

        return tds

    @staticmethod
    def _restart_transaction(tds: TDSConnection, sql: bytes) -> None:
        """End the transaction with sql and start a new one (blocking, run in executor)."""
        with tds.lock:
            tds.execute_sql(sql)
            tds.execute_sql(b"BEGIN TRAN")

    def _set_autocommit(self, tds: TDSConnection, status: bool) -> None:
        """Change the autocommit mode (blocking, run in executor)."""
        with tds.lock:
            tds.execute_sql(b"ROLLBACK TRAN" if status else b"BEGIN TRAN")
            self._autocommit = status

    @staticmethod
    def _close_tds_connection(tds: TDSConnection, rollback: bool) -> None:
        """Close TDS connection (blocking, run in executor)."""
        with tds.lock:
            if rollback:
                try:
                    tds.execute_sql(b"ROLLBACK TRAN")
                except Exception:
                    pass

            tds.close()

    @property
    def connected(self) -> bool:
        """Check if connection is open."""
        return self._connected and (self._tds_conn is not None and self._tds_conn.connected)

    @property
    def autocommit_state(self) -> bool:
        """Get autocommit state."""
        return self._autocommit

    @property
    def as_dict(self) -> bool:
        """Get default as_dict."""
        return self._as_dict

    @as_dict.setter
    def as_dict(self, value: bool) -> None:
        self._as_dict = value

    @property
    def arraysize(self) -> int:
        """Get default arraysize."""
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

    async def cursor(
        self,
        as_dict: bool | None = None,
        arraysize: int | None = None,
    ) -> AsyncCursor:
        """
        Create an async cursor.

        Args:
            as_dict: Return rows as dicts.
            arraysize: Default fetch size.

        Returns:
            AsyncCursor instance.
        """
        if as_dict is None:
            as_dict = self._as_dict
        if arraysize is None:
            arraysize = self._arraysize

        return AsyncCursor(self, as_dict, arraysize)

    async def commit(self) -> None:
        """Commit current transaction."""
        if self._autocommit:
            return

        tds = await self._get_tds_connection()

        try:
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(None, self._restart_transaction, tds, b"COMMIT TRAN")
        except Exception as e:
            raise OperationalError(f"Failed to commit: {e}")

    async def rollback(self) -> None:
        """Rollback current transaction."""
        if self._autocommit:
            return

        tds = await self._get_tds_connection()

        try:
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(None, self._restart_transaction, tds, b"ROLLBACK TRAN")
        except Exception as e:
            if "no corresponding BEGIN TRANSACTION" not in str(e):
                raise OperationalError(f"Failed to rollback: {e}")

    async def close(self) -> None:
        """Close the connection."""
        tds = self._tds_conn
        self._tds_conn = None
        self._connected = False

        if tds is not None:
            # Waits for a thread that still uses the connection after a cancelled task
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(
                None, self._close_tds_connection, tds, not self._autocommit,
            )

    async def autocommit(self, status: bool) -> None:
        """
        Enable or disable autocommit.

        Args:
            status: True to enable, False to disable.
        """
        if status == self._autocommit:
            return

        tds = await self._get_tds_connection()

        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, self._set_autocommit, tds, status)

    async def __aenter__(self) -> AsyncConnection:
        """Async context manager entry."""
        await self._connect()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        """Async context manager exit."""
        if exc_type is None:
            await self.commit()
        else:
            await self.rollback()
        await self.close()

    def __del__(self) -> None:
        """Destructor."""
        # Do not close it here: after a cancelled task a thread may still use it, and
        # waiting would stop the event loop. It closes when nothing refers to it.
        self._tds_conn = None


async def async_connect(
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
) -> AsyncConnection:
    """
    Create an async connection to SQL Server.

    Args:
        server: Server hostname.
        user: Username.
        password: Password.
        database: Database name.
        timeout: Query timeout.
        login_timeout: Login timeout.
        charset: Character set.
        as_dict: Return dicts by default.
        appname: Application name.
        port: TCP port.
        encryption: Encryption level.
        read_only: Read-only intent.
        autocommit: Autocommit mode.
        tds_version: TDS version.
        arraysize: Default fetch size.

    Returns:
        AsyncConnection instance.

    Example:
        >>> conn = await apymssql.async_connect("localhost", "sa", "password")
        >>> async with conn.cursor() as cursor:
        ...     await cursor.execute("SELECT 1")
        ...     print(await cursor.fetchone())
    """
    conn = AsyncConnection(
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

    await conn._connect()
    return conn


def create_pool(
    server: str = "localhost",
    user: str | None = None,
    password: str | None = None,
    database: str = "",
    min_size: int = 1,
    max_size: int = 10,
    **kwargs: Any,
) -> "ConnectionPool":
    """
    Create a connection pool.

    Args:
        server: Server hostname.
        user: Username.
        password: Password.
        database: Database name.
        min_size: Minimum pool size.
        max_size: Maximum pool size.
        **kwargs: Additional connection arguments.

    Returns:
        ConnectionPool instance.
    """
    from apymssql.pool import ConnectionPool

    return ConnectionPool(
        server=server,
        user=user,
        password=password,
        database=database,
        min_size=min_size,
        max_size=max_size,
        **kwargs,
    )
