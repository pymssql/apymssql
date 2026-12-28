"""
Asynchronous Cursor implementation for apymssql.
"""

from __future__ import annotations

import asyncio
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
        self._description: list[tuple] | None = None
        self._rownumber = 0
        self._rowcount = -1
        self._request: int | None = None  # Statement that the results belong to
        self._finished = True  # No rows left in the current result set
        self._no_more_sets = True
        self._interrupted = False

    @property
    def description(self) -> list[tuple] | None:
        """Get column descriptions."""
        return self._description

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

    # The blocking work of the methods below, for AsyncConnection._run()

    @staticmethod
    def _execute(tds: TDSConnection, query: bytes) -> tuple[int, list[tuple], int]:
        """Execute a query; return its request, column descriptions and row count."""
        request = tds.execute_sql(query)
        return request, tds.get_column_descriptions(), tds.rows_affected

    @staticmethod
    def _fetch_rows(
        tds: TDSConnection, row_format: int, size: int | None, request: int,
    ) -> tuple[list[tuple | dict], int | None]:
        """Fetch rows; return them and, after the last row, the row count."""
        rows = tds.fetch_rows(row_format, size, request)
        finished = size is None or len(rows) < size
        return rows, tds.rows_affected if finished else None

    @staticmethod
    def _next_result(tds: TDSConnection, request: int) -> tuple[list[tuple], int] | None:
        """Move to the next result set; return its descriptions and row count, or None."""
        if not tds.next_result(request):
            return None
        return tds.get_column_descriptions(), tds.rows_affected

    async def _read(self, function: Callable[..., Any], *args: Any) -> Any:
        """Call a function that reads results of the last statement."""
        tds = await self._check_connection()._get_tds_connection()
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

        try:
            query = format_query(operation, params)

            # Run sync execute in thread pool
            self._request, self._description, self._rowcount = await conn._run(
                tds, self._execute, query,
            )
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
        """Fetch up to size rows, or all remaining rows, in one executor call."""
        await self._check_connection()._get_tds_connection()
        self._check_interrupted()

        if self._description is None:
            raise OperationalError("No query executed")
        if self._finished:
            return []

        row_format = ROW_FORMAT_DICT if self._as_dict else ROW_FORMAT_TUPLE

        # Run sync fetch in thread pool
        try:
            rows, rowcount = await self._read(self._fetch_rows, row_format, size)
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
                format_param(p) for p in parameters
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
        await self._check_connection()._get_tds_connection()
        self._check_interrupted()
        if self._no_more_sets:
            return None

        try:
            result = await self._read(self._next_result)
        except Exception as e:
            raise OperationalError(f"Failed to move to the next result set: {e}")

        if result is not None:
            self._description, self._rowcount = result
            self._rownumber = 0
            self._finished = False
            return True

        self._finished = self._no_more_sets = True
        return None
