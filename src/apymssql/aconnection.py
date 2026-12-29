"""
Asynchronous Connection implementation for apymssql.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any, Callable

from apymssql._tds import TDSConnection
from apymssql.acursor import AsyncCursor
from apymssql.exceptions import InterfaceError, OperationalError
from apymssql.utils import (
    DEFAULT_READ_AHEAD_COUNT,
    AwaitableContext,
    commit_transaction,
    parse_encryption,
    parse_tds_version,
    rollback_transaction,
)

if TYPE_CHECKING:
    from apymssql.pool import ConnectionPool


# How often to let other tasks run while the rest of an answer is probably on its way
MAX_LOOP_TURNS = 3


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
        read_ahead_count: int = DEFAULT_READ_AHEAD_COUNT,
        use_datetime2: bool = False,
    ) -> None:
        """Initialize connection parameters."""
        if read_ahead_count < 0:
            raise ValueError("read_ahead_count must be >= 0")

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
        self._read_ahead_count = read_ahead_count
        self._use_datetime2 = use_datetime2

        self._tds_version = parse_tds_version(tds_version)
        self._encryption = parse_encryption(encryption)

        # What a pool restores when the connection is released
        self._defaults = (autocommit, as_dict, arraysize)

        self._tds_conn: TDSConnection | None = None
        self._closed = False
        self._lock = asyncio.Lock()
        self._use_loop = True  # False if the event loop cannot wait for sockets
        self._loop_free = asyncio.Event()  # Not set while _run_in_loop() is running
        self._loop_free.set()
        self._thread_calls = 0  # Calls of _run() that wait for a thread or use one

    async def _get_tds_connection(self) -> TDSConnection:
        """
        Get the TDS connection; connect if this has never been done.

        This waits for a statement of another task that _run_in_loop() executes. Use the
        result before the next await, so that no other task can start one.
        """
        if self._tds_conn is None and not self._closed:
            async with self._lock:
                if self._tds_conn is None and not self._closed:
                    await self._connect()
                    if self._closed:  # close() was called meanwhile
                        tds, self._tds_conn = self._tds_conn, None
                        loop = asyncio.get_running_loop()
                        await loop.run_in_executor(None, tds.close)
        while not self._loop_free.is_set():
            await self._loop_free.wait()
        # Do not connect again: the transaction and temporary tables are gone
        if not self.connected:
            raise InterfaceError("Connection is closed")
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
        except Exception as e:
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
            # Start transaction if not autocommit
            first_sql=b"" if self._autocommit else b"BEGIN TRAN",
        )

        if self._timeout > 0:
            tds.set_query_timeout(self._timeout)

        return tds

    def _set_autocommit_mode(self, tds: TDSConnection, status: bool) -> None:
        """Change the autocommit mode (blocking, run in executor)."""
        tds.execute_sql(
            b"IF @@TRANCOUNT > 0 ROLLBACK TRAN" if status else b"BEGIN TRAN")
        self._autocommit = status

    async def _run(self, tds: TDSConnection, function: Callable[..., Any], *args: Any) -> Any:
        """
        Call function(tds, *args) in a worker thread that holds the lock of the connection.

        When the task is cancelled, a function that is running goes on, and later calls
        wait for it. One that still waits for the lock must not run any more: the
        connection may have another user by then.
        """
        abandoned = False

        def work() -> Any:
            with tds.lock:
                return None if abandoned else function(tds, *args)

        self._thread_calls += 1
        try:
            return await asyncio.get_running_loop().run_in_executor(None, work)
        except asyncio.CancelledError:
            abandoned = True
            raise
        finally:
            self._thread_calls -= 1

    async def _run_in_loop(
        self, tds: TDSConnection, query: bytes, finish: Callable[..., Any], *args: Any,
    ) -> Any:
        """
        Execute a query and return finish(tds, request, *args), if possible without a thread.

        Return None if the query was not sent. The event loop never waits for the server:
        if the answer is long or arrives slowly, a thread reads it.

        If this is cancelled, the next statement cancels the query on the server.
        """
        # A call that waits for the lock could get it before the thread that reads the
        # answer, and then cancel this query
        if not self._use_loop or self._thread_calls or not tds.send_sql(query):
            return None
        self._loop_free.clear()
        try:
            try:
                request = tds.request
                if await self._wait_for_answer(tds):
                    return finish(tds, request, *args)
            finally:
                tds.lock.release()
            return await self._run(tds, finish, request, *args)
        finally:
            self._loop_free.set()

    async def _wait_for_answer(self, tds: TDSConnection) -> bool:
        """Wait for the answer; return False if a thread has to read it."""
        loop = asyncio.get_running_loop()
        fd = tds.fileno()
        readable = loop.create_future()
        try:
            loop.add_reader(fd, _set_readable, readable)
        except NotImplementedError:  # The default event loop of Windows
            self._use_loop = False
            return False
        try:
            await readable
        finally:
            loop.remove_reader(fd)

        complete = tds.response_complete()
        for _ in range(MAX_LOOP_TURNS):
            if complete is not False:
                break
            await asyncio.sleep(0)
            complete = tds.response_complete()
        return complete is True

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
        """Check if connection is open; False also after a statement found it lost."""
        return self._tds_conn is not None and self._tds_conn.connected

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

    def cursor(
        self,
        as_dict: bool | None = None,
        arraysize: int | None = None,
    ) -> AwaitableContext:
        """
        Create an async cursor: "await conn.cursor()" or "async with conn.cursor()".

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

        return AwaitableContext(
            self._create_cursor(as_dict, arraysize), self._close_cursor,
        )

    async def _create_cursor(self, as_dict: bool, arraysize: int) -> AsyncCursor:
        return AsyncCursor(self, as_dict, arraysize)

    @staticmethod
    async def _close_cursor(cursor: AsyncCursor) -> None:
        cursor.close()

    async def commit(self) -> None:
        """Commit current transaction."""
        if self._autocommit:
            return

        tds = await self._get_tds_connection()

        try:
            await self._run(tds, commit_transaction)
        except Exception as e:
            raise OperationalError(f"Failed to commit: {e}")

    async def rollback(self) -> None:
        """Rollback current transaction."""
        if self._autocommit:
            return

        tds = await self._get_tds_connection()

        try:
            await self._run(tds, rollback_transaction)
        except Exception as e:
            raise OperationalError(f"Failed to rollback: {e}")

    async def close(self) -> None:
        """Close the connection."""
        self._closed = True
        tds = self._tds_conn
        self._tds_conn = None

        if tds is not None:
            while not self._loop_free.is_set():
                await self._loop_free.wait()
            # Waits for a thread that still uses the connection after a cancelled task
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(
                None, self._close_tds_connection, tds, not self._autocommit,
            )

    def _busy(self) -> bool:
        """Check if a thread or another task still uses the connection."""
        tds = self._tds_conn
        if tds is None:
            return False
        if not self._loop_free.is_set():  # The lock is reentrant and does not tell this
            return True
        if tds.lock.acquire(blocking=False):
            tds.lock.release()
            return False
        return True

    async def _reset(self) -> None:
        """Give the connection the state of a new one, for the next user of a pool."""
        tds = await self._get_tds_connection()
        autocommit, _, _ = self._defaults
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, tds.reset, b"" if autocommit else b"BEGIN TRAN")
        # Only now: a cancelled autocommit() may have finished just before the reset
        self._autocommit, self._as_dict, self._arraysize = self._defaults

    async def autocommit(self, status: bool) -> None:
        """
        Enable or disable autocommit.

        Args:
            status: True to enable, False to disable.
        """
        if status == self._autocommit:
            return

        tds = await self._get_tds_connection()

        await self._run(tds, self._set_autocommit_mode, status)

    async def __aenter__(self) -> AsyncConnection:
        """Async context manager entry."""
        await self._get_tds_connection()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        """Async context manager exit."""
        if self._closed:
            return
        try:
            if exc_type is None:
                await self.commit()
        finally:
            await self.close()  # Rolls back what was not committed

    def __del__(self) -> None:
        """Destructor."""
        # Do not close it here: after a cancelled task a thread may still use it, and
        # waiting would stop the event loop. It closes when nothing refers to it.
        self._tds_conn = None


def _set_readable(future: asyncio.Future) -> None:
    if not future.done():
        future.set_result(None)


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
    read_ahead_count: int = DEFAULT_READ_AHEAD_COUNT,
    use_datetime2: bool = False,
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
        read_ahead_count: Rows that execute() reads ahead, to fetch them without a thread.
        use_datetime2: Send datetimes with microseconds, as DATETIME2 accepts, instead of
            milliseconds, as DATETIME accepts.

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
        read_ahead_count=read_ahead_count,
        use_datetime2=use_datetime2,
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
