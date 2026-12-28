"""
Asynchronous Cursor implementation for apymssql.
"""

from __future__ import annotations

import threading
from typing import TYPE_CHECKING, Any, AsyncIterator, Sequence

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

    # The blocking work of the methods below. It runs in a worker thread and holds the
    # lock, because the task may be cancelled and the connection used again meanwhile.

    @staticmethod
    def _execute(
        tds: TDSConnection, query: bytes, abandoned: threading.Event,
    ) -> tuple[list[tuple], int]:
        """Execute a query; return the column descriptions and the row count."""
        with tds.lock:
            tds.execute_sql(query, abandoned)
            return tds.get_column_descriptions(), tds.rows_affected

    @staticmethod
    def _fetch_rows(
        tds: TDSConnection, row_format: int, size: int | None,
    ) -> tuple[list[tuple | dict], int | None]:
        """Fetch rows; return them and, after the last row, the row count."""
        with tds.lock:
            rows = tds.fetch_rows(row_format, size)
            finished = size is None or len(rows) < size
            return rows, tds.rows_affected if finished else None

    @staticmethod
    def _next_result(tds: TDSConnection) -> list[tuple] | None:
        """Move to the next result set; return its descriptions or None."""
        with tds.lock:
            return tds.get_column_descriptions() if tds.next_result() else None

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
        import asyncio

        conn = self._check_connection()
        tds = await conn._get_tds_connection()
        abandoned = threading.Event()

        self._description = None
        self._rownumber = 0
        self._rowcount = -1

        try:
            query = format_query(operation, params)

            # Run sync execute in thread pool
            loop = asyncio.get_running_loop()
            self._description, self._rowcount = await loop.run_in_executor(
                None, self._execute, tds, query, abandoned,
            )

            if self._as_dict and self._description:
                columns_without_names = [
                    idx for idx, desc in enumerate(self._description)
                    if not desc[0]
                ]
                if columns_without_names:
                    raise ColumnsWithoutNamesError(columns_without_names)

        except asyncio.CancelledError:
            # The thread goes on; the next statement waits for it and drops its results
            abandoned.set()
            raise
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
        self._description = None
        self._rowcount = 0

        for params in seq_of_params:
            await self.execute(operation, params)
            if self._rowcount >= 0:
                self._rowcount += self._rowcount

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
        import asyncio

        conn = self._check_connection()
        tds = await conn._get_tds_connection()

        if self._description is None:
            raise OperationalError("No query executed")

        row_format = ROW_FORMAT_DICT if self._as_dict else ROW_FORMAT_TUPLE

        # Run sync fetch in thread pool
        loop = asyncio.get_running_loop()
        try:
            rows, rowcount = await loop.run_in_executor(
                None, self._fetch_rows, tds, row_format, size,
            )
        except Exception as e:
            raise OperationalError(f"Fetch failed: {e}")

        if rowcount is not None:
            self._rowcount = rowcount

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
        """Move to next result set."""
        import asyncio

        conn = self._check_connection()
        tds = await conn._get_tds_connection()

        loop = asyncio.get_running_loop()
        try:
            description = await loop.run_in_executor(None, self._next_result, tds)
        except Exception as e:
            raise OperationalError(f"Failed to move to the next result set: {e}")

        if description is not None:
            self._description = description
            self._rownumber = 0
            return True

        return None
