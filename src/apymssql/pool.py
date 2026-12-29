"""
Asynchronous connection pool for apymssql.
"""

from __future__ import annotations

import asyncio
from collections import deque
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, AsyncGenerator

from apymssql.utils import DEFAULT_READ_AHEAD_COUNT, AwaitableContext

if TYPE_CHECKING:
    from apymssql.aconnection import AsyncConnection


class ConnectionPool:
    """
    Async connection pool for SQL Server connections.

    Manages a pool of connections for efficient reuse.

    Example:
        >>> pool = apymssql.create_pool("localhost", "sa", "password", min_size=2, max_size=10)
        >>> async with pool.acquire() as conn:
        ...     async with conn.cursor() as cursor:
        ...         await cursor.execute("SELECT 1")
        ...         print(await cursor.fetchone())
        >>> await pool.close()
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
        min_size: int = 1,
        max_size: int = 10,
        read_ahead_count: int = DEFAULT_READ_AHEAD_COUNT,
        use_datetime2: bool = False,
    ) -> None:
        """
        Initialize connection pool.

        Args:
            server: Server hostname.
            port: TCP port.
            user: Username.
            password: Password.
            database: Database name.
            charset: Character set.
            appname: Application name.
            timeout: Query timeout.
            login_timeout: Login timeout.
            autocommit: Autocommit mode.
            tds_version: TDS version.
            encryption: Encryption level.
            read_only: Read-only intent.
            as_dict: Default dict mode.
            arraysize: Default fetch size.
            min_size: Minimum connections.
            max_size: Maximum connections.
            read_ahead_count: Rows that execute() reads ahead.
            use_datetime2: Send datetimes with microseconds, as DATETIME2 accepts, instead of
                milliseconds, as DATETIME accepts.
        """
        self._conn_params = {
            "server": server,
            "port": port,
            "user": user,
            "password": password,
            "database": database,
            "charset": charset,
            "appname": appname,
            "timeout": timeout,
            "login_timeout": login_timeout,
            "autocommit": autocommit,
            "tds_version": tds_version,
            "encryption": encryption,
            "read_only": read_only,
            "as_dict": as_dict,
            "arraysize": arraysize,
            "read_ahead_count": read_ahead_count,
            "use_datetime2": use_datetime2,
        }

        self._min_size = min_size
        self._max_size = max_size
        self._idle: deque[AsyncConnection] = deque()
        self._lent: set[AsyncConnection] = set()
        self._size = 0
        # One slot for each connection that is lent, so release() always wakes a waiter
        self._slots = asyncio.Semaphore(max_size)
        self._releases: set[asyncio.Task] = set()
        self._closed = False

    async def _create_connection(self) -> AsyncConnection:
        """Create a new connection."""
        from apymssql.aconnection import AsyncConnection

        conn = AsyncConnection(**self._conn_params)
        await conn._connect()
        self._size += 1
        return conn

    async def _discard(self, conn: AsyncConnection) -> None:
        """Close a connection that leaves the pool."""
        self._size -= 1
        await conn.close()

    async def initialize(self) -> None:
        """Initialize the pool with minimum connections."""
        for _ in range(self._min_size):
            self._idle.append(await self._create_connection())

    def acquire(self) -> AwaitableContext:
        """
        Acquire a connection from the pool.

        Use "async with pool.acquire() as conn", or "conn = await pool.acquire()" and
        then release(conn).

        Returns:
            AsyncConnection instance.
        """
        return AwaitableContext(self._acquire(), self.release)

    async def _acquire(self) -> AsyncConnection:
        if self._closed:
            raise RuntimeError("Pool is closed")

        await self._slots.acquire()
        try:
            conn = None
            while conn is None:
                if self._closed:
                    raise RuntimeError("Pool is closed")
                if not self._idle:
                    conn = await self._create_connection()
                    break
                conn = self._idle.popleft()
                if not conn._tds_conn.is_alive():
                    dead, conn = conn, None
                    await self._discard(dead)
        except BaseException:
            self._slots.release()
            raise

        self._lent.add(conn)
        return conn

    async def release(self, conn: AsyncConnection) -> None:
        """
        Release a connection back to the pool.

        The next user gets it in the state of a new connection: a transaction that was not
        committed is rolled back, and temporary tables and settings are gone.

        Args:
            conn: Connection to release.
        """
        if conn not in self._lent:
            raise RuntimeError("The connection was not acquired from this pool")
        self._lent.remove(conn)

        # A task of its own, so that cancelling the caller does not lose the connection
        task = asyncio.create_task(self._take_back(conn))
        self._releases.add(task)
        task.add_done_callback(self._releases.discard)
        # After a cancelled query the server may be busy for long; do not wait for that
        if not conn._busy():
            await asyncio.shield(task)

    async def _take_back(self, conn: AsyncConnection) -> None:
        """Reset a released connection, or close it if that is not possible."""
        try:
            if not self._closed and conn.connected:
                try:
                    await conn._reset()
                except Exception:
                    pass  # The connection is lost or unusable
                else:
                    if not self._closed:
                        self._idle.append(conn)
                        return
            await self._discard(conn)
        finally:
            self._slots.release()

    @asynccontextmanager
    async def connection(self) -> AsyncGenerator[AsyncConnection, None]:
        """
        Context manager for acquiring and releasing a connection.

        Yields:
            AsyncConnection instance.
        """
        conn = await self.acquire()
        try:
            yield conn
        finally:
            await self.release(conn)

    # Alias for compatibility
    @asynccontextmanager
    async def acquire_connection(self) -> AsyncGenerator[AsyncConnection, None]:
        """Alias for connection() context manager."""
        async with self.connection() as conn:
            yield conn

    async def close(self) -> None:
        """
        Close all connections in the pool.

        Connections that are still in use are closed when they are released.
        """
        self._closed = True

        while self._idle:
            await self._discard(self._idle.popleft())
        if self._releases:
            await asyncio.gather(*self._releases, return_exceptions=True)

    async def __aenter__(self) -> ConnectionPool:
        """Async context manager entry."""
        await self.initialize()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        """Async context manager exit."""
        await self.close()

    @property
    def size(self) -> int:
        """Get current pool size."""
        return self._size

    @property
    def available(self) -> int:
        """Get number of available connections."""
        return len(self._idle)

    @property
    def closed(self) -> bool:
        """Check if pool is closed."""
        return self._closed

    async def _run(self, operation: str, params: Any, fetch: str) -> Any:
        """Execute a query, call the fetch method, and commit."""
        async with self.connection() as conn:
            async with conn.cursor() as cursor:
                await cursor.execute(operation, params)
                result = await getattr(cursor, fetch)()
                # Committing drops unread results, which can stop the later statements
                while await cursor.nextset():
                    pass
            await conn.commit()
            return result

    async def execute(
        self,
        operation: str,
        params: Any = None,
    ) -> Any:
        """
        Execute a query using a pooled connection, and commit.

        Args:
            operation: SQL statement.
            params: Query parameters.

        Returns:
            Query result.
        """
        return await self._run(operation, params, "fetchall")

    async def fetchone(
        self,
        operation: str,
        params: Any = None,
    ) -> tuple | dict | None:
        """
        Execute a query, fetch one row, and commit.

        Args:
            operation: SQL statement.
            params: Query parameters.

        Returns:
            Single row or None.
        """
        return await self._run(operation, params, "fetchone")

    async def fetchall(
        self,
        operation: str,
        params: Any = None,
    ) -> list[tuple | dict]:
        """
        Execute a query, fetch all rows, and commit.

        Args:
            operation: SQL statement.
            params: Query parameters.

        Returns:
            List of rows.
        """
        return await self._run(operation, params, "fetchall")

    async def fetchval(
        self,
        operation: str,
        params: Any = None,
        column: int = 0,
    ) -> Any:
        """
        Execute a query, fetch a single value, and commit.

        Args:
            operation: SQL statement.
            params: Query parameters.
            column: Column index.

        Returns:
            Single value.
        """
        row = await self.fetchone(operation, params)
        if row is None:
            return None
        if isinstance(row, dict):
            return list(row.values())[column]
        return row[column]
