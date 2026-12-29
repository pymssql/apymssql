"""
Asynchronous Cursor implementation for apymssql.
"""

from __future__ import annotations

import asyncio
from collections import deque
from typing import TYPE_CHECKING, Any, AsyncIterator, Callable, Sequence

from apymssql._tds import ROW_FORMAT_DICT, ROW_FORMAT_TUPLE, TDSConnection
from apymssql.exceptions import (
    ColumnsWithoutNamesError,
    InterfaceError,
    OperationalError,
)
from apymssql.types import NoParams
from apymssql.utils import format_param, format_query

if TYPE_CHECKING:
    from apymssql.aconnection import AsyncConnection


class AsyncCursor:
    """
    Asynchronous cursor for executing SQL queries.

    This cursor provides async/await access to SQL Server.
    """

    def __init__(
        self,
        connection: AsyncConnection,
        as_dict: bool = False,
        arraysize: int = 1,
    ) -> None:
        """
        Initialize async cursor.

        Args:
            connection: Parent async connection.
            as_dict: Return rows as dictionaries.
            arraysize: Default fetch size.
        """
        self._connection = connection
        self._as_dict = as_dict
        self._arraysize = arraysize
        self._use_datetime2 = connection._use_datetime2
        self._description: list[tuple] | None = None
        self._rownumber = 0
        self._rowcount = -1
        self._request: int | None = None  # Statement that the results belong to
        self._finished = True  # No rows left in the current result set
        self._no_more_sets = True
        self._interrupted = False
        self._drop_ahead()

    def _drop_ahead(self) -> None:
        self._ahead: deque[tuple | dict] = deque()  # Rows that were read ahead
        self._ahead_rowcount: int | None = None  # Set if the last row was read ahead
        self._ahead_error: Exception | None = None  # The error after the rows

    @property
    def description(self) -> list[tuple] | None:
        """Get column descriptions; None without a result set."""
        return self._description or None

    @property
    def rowcount(self) -> int:
        """Get rows affected by last execute."""
        return self._rowcount

    @property
    def rownumber(self) -> int:
        """Get current row number."""
        return self._rownumber

    @property
    def arraysize(self) -> int:
        """Get/set default fetch size."""
        return self._arraysize

    @arraysize.setter
    def arraysize(self, value: int) -> None:
        if value < 0:
            raise ValueError("arraysize must be >= 0")
        self._arraysize = value

    def _check_connection(self):
        """Check that connection is valid."""
        if self._connection is None:
            raise InterfaceError("Cursor is closed")
        return self._connection

    async def _get_tds(self, ready: bool) -> TDSConnection:
        """Get the TDS connection; if ready, nothing more has to be read from it."""
        conn = self._check_connection()
        tds = conn._tds_conn
        # What was read ahead stays valid if the connection was lost while reading
        if ready and tds is not None and tds.request == self._request:
            return tds
        return await conn._get_tds_connection()

    @property
    def _row_format(self) -> int:
        return ROW_FORMAT_DICT if self._as_dict else ROW_FORMAT_TUPLE

    # The blocking work of the methods below, for AsyncConnection._run()

    @staticmethod
    def _read_ahead(
        tds: TDSConnection, row_format: int, count: int,
    ) -> tuple[list[tuple | dict], int | None, Exception | None]:
        """Read rows; return them, after the last row the row count, and the error."""
        rows: list[tuple | dict] = []
        try:
            tds.fetch_rows(row_format, count, None, rows)
            return rows, tds.rows_affected if len(rows) < count else None, None
        except Exception as e:
            # For the fetch that gets to it. The traceback would keep the connection alive
            return rows, None, e.with_traceback(None)

    @classmethod
    def _describe(cls, tds: TDSConnection, row_format: int, count: int) -> tuple:
        """Return descriptions and row count of the result set, and rows read ahead."""
        description, rowcount = tds.get_column_descriptions(), tds.rows_affected
        ahead = cls._read_ahead(tds, row_format, count) if description else ([], None, None)
        return description, rowcount, ahead

    @classmethod
    def _execute(
        cls, tds: TDSConnection, query: bytes, row_format: int, count: int,
    ) -> tuple[int, tuple]:
        """Execute a query; return its request and the first result set."""
        return tds.execute_sql(query), cls._describe(tds, row_format, count)

    @classmethod
    def _finish(
        cls, tds: TDSConnection, request: int, row_format: int, count: int,
    ) -> tuple[int, tuple]:
        """Do the rest of _execute() for a query that was already sent."""
        return tds.finish_sql(request), cls._describe(tds, row_format, count)

    @staticmethod
    def _fetch_rows(
        tds: TDSConnection, row_format: int, size: int | None, request: int,
    ) -> tuple[list[tuple | dict], int | None]:
        """Fetch rows; return them and, after the last row, the row count."""
        rows = tds.fetch_rows(row_format, size, request)
        finished = size is None or len(rows) < size
        return rows, tds.rows_affected if finished else None

    @classmethod
    def _next_result(
        cls, tds: TDSConnection, row_format: int, count: int, request: int,
    ) -> tuple | None:
        """Move to the next result set and return it, or None."""
        if not tds.next_result(request):
            return None
        return cls._describe(tds, row_format, count)

    def _set_result(self, description: list[tuple], rowcount: int, ahead: tuple) -> None:
        self._description, self._rowcount = description, rowcount
        rows, self._ahead_rowcount, self._ahead_error = ahead
        self._ahead = deque(rows)

    async def _read(
        self, tds: TDSConnection, function: Callable[..., Any], *args: Any,
    ) -> Any:
        """Call a function that reads results of the last statement."""
        try:
            return await self._connection._run(tds, function, *args, self._request)
        except asyncio.CancelledError:
            self._interrupted = True  # The thread may have read rows that nobody got
            raise

    def _check_interrupted(self) -> None:
        if self._interrupted:
            raise OperationalError(
                "Rows were lost when a fetch was cancelled; execute the query again")

    async def execute(
        self,
        operation: str,
        params: Any = NoParams,
    ) -> AsyncCursor:
        """
        Execute a SQL statement asynchronously.

        Args:
            operation: SQL statement.
            params: Parameters to substitute.

        Returns:
            self for method chaining.
        """
        conn = self._check_connection()
        tds = await conn._get_tds_connection()

        self._description = None
        self._rownumber = 0
        self._rowcount = -1
        self._finished = self._no_more_sets = True
        self._interrupted = False
        self._drop_ahead()

        try:
            query = format_query(operation, params, self._use_datetime2)

            options = (self._row_format, conn._read_ahead_count)
            answer = await conn._run_in_loop(tds, query, self._finish, *options)
            if answer is None:
                # Run sync execute in thread pool
                answer = await conn._run(tds, self._execute, query, *options)
            self._request, result = answer
            self._set_result(*result)
            self._finished = self._no_more_sets = not self._description

            if self._as_dict and self._description:
                columns_without_names = [
                    idx for idx, desc in enumerate(self._description)
                    if not desc[0]
                ]
                if columns_without_names:
                    raise ColumnsWithoutNamesError(columns_without_names)

        except Exception as e:
            if isinstance(e, (InterfaceError, ColumnsWithoutNamesError)):
                raise
            raise OperationalError(f"Query execution failed: {e}")

        return self

    async def executemany(
        self,
        operation: str,
        seq_of_params: Sequence[Any],
    ) -> AsyncCursor:
        """
        Execute a SQL statement multiple times.

        Args:
            operation: SQL statement.
            seq_of_params: Sequence of parameter sequences.

        Returns:
            self for method chaining.
        """
        self._check_connection()

        self._description = None
        self._rowcount = total = 0

        for params in seq_of_params:
            await self.execute(operation, params)
            # -1 means unknown, which makes the sum unknown too
            total = -1 if total < 0 or self._rowcount < 0 else total + self._rowcount

        self._rowcount = total

        return self

    async def fetchone(self) -> tuple | dict | None:
        """
        Fetch the next row asynchronously.

        Returns:
            Row as tuple or dict, or None.
        """
        rows = await self._fetch(1)
        return rows[0] if rows else None

    async def _fetch(self, size: int | None) -> list[tuple | dict]:
        """Fetch up to size rows, or all remaining rows, in at most one executor call."""
        enough = size is not None and size <= len(self._ahead)
        ready = (enough or self._ahead_rowcount is not None
                 or self._ahead_error is not None)
        tds = await self._get_tds(ready)
        self._check_interrupted()

        if self._description is None:
            raise OperationalError("No query executed")
        if self._finished:
            return []

        if ready and tds.request != self._request:
            self._drop_ahead()
            raise OperationalError(
                "Fetch failed: A newer statement on this connection dropped the results")

        if enough:
            rows, rowcount = [self._ahead.popleft() for _ in range(size)], None
        else:
            rows, rowcount, error = (
                list(self._ahead), self._ahead_rowcount, self._ahead_error)
            self._drop_ahead()
            if error is not None:
                raise OperationalError(f"Fetch failed: {error}") from error
            try:
                if not ready:
                    # Run sync fetch in thread pool
                    more, rowcount = await self._read(
                        tds, self._fetch_rows, self._row_format,
                        None if size is None else size - len(rows),
                    )
                    rows += more
            except Exception as e:
                raise OperationalError(f"Fetch failed: {e}")

        if rowcount is not None:
            self._rowcount = rowcount
            self._finished = True

        self._rownumber += len(rows)
        return rows

    async def fetchmany(
        self,
        size: int | None = None,
    ) -> list[tuple | dict]:
        """
        Fetch multiple rows asynchronously.

        Args:
            size: Number of rows to fetch.

        Returns:
            List of rows.
        """
        if size is None:
            size = self._arraysize
        else:
            self._arraysize = size

        return await self._fetch(size)

    async def fetchall(self) -> list[tuple | dict]:
        """
        Fetch all remaining rows asynchronously.

        Returns:
            List of rows.
        """
        return await self._fetch(None)

    def close(self) -> None:
        """Close the cursor."""
        self._connection = None
        self._description = None
        self._drop_ahead()

    def __aiter__(self) -> AsyncCursor:
        """Async iteration over rows."""
        return self

    async def __anext__(self) -> tuple | dict:
        """Get next row for async iteration."""
        row = await self.fetchone()
        if row is None:
            raise StopAsyncIteration
        return row

    async def __aenter__(self) -> AsyncCursor:
        """Async context manager entry."""
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        """Async context manager exit."""
        self.close()

    def setinputsizes(self, sizes: Sequence[Any] | None = None) -> None:
        """Set input sizes (no-op)."""
        pass

    def setoutputsize(self, size: int, column: int = 0) -> None:
        """Set output size (no-op)."""
        pass

    async def callproc(
        self,
        procname: str,
        parameters: Sequence[Any] | None = None,
    ) -> tuple:
        """
        Call a stored procedure asynchronously.

        Args:
            procname: Procedure name.
            parameters: Parameters.

        Returns:
            Output parameters tuple.
        """
        if parameters:
            param_str = ", ".join(
                format_param(p, use_n_prefix=True, use_datetime2=self._use_datetime2)
                for p in parameters
            )
            sql = f"EXEC {procname} {param_str}"
        else:
            sql = f"EXEC {procname}"

        await self.execute(sql)
        return tuple()

    async def nextset(self) -> bool | None:
        """
        Move to the next result set and drop the unread rows of the current one.

        Results without columns, such as the row count of an INSERT, are skipped.

        Returns:
            True if more results, None if no more results.
        """
        tds = await self._get_tds(ready=self._ahead_error is not None)
        self._check_interrupted()
        if self._no_more_sets:
            return None

        error = self._ahead_error if tds.request == self._request else None
        self._drop_ahead()
        if error is not None:
            raise OperationalError(
                f"Failed to move to the next result set: {error}") from error
        try:
            result = await self._read(
                tds, self._next_result, self._row_format,
                self._connection._read_ahead_count,
            )
        except Exception as e:
            raise OperationalError(f"Failed to move to the next result set: {e}")

        if result is not None:
            self._set_result(*result)
            self._rownumber = 0
            self._finished = False
            return True

        self._finished = self._no_more_sets = True
        return None
