"""
Synchronous Cursor implementation for apymssql.
DB-API 2.0 compliant cursor class.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Iterator, Sequence

from apymssql._tds import ROW_FORMAT_DICT, ROW_FORMAT_TUPLE, TDSConnection
from apymssql.exceptions import (
    ColumnsWithoutNamesError,
    InterfaceError,
    OperationalError,
)
from apymssql.types import NoParams
from apymssql.utils import format_param, format_query

if TYPE_CHECKING:
    from apymssql.connection import Connection


class Cursor:
    """
    DB-API 2.0 compliant cursor for executing SQL queries.

    This cursor provides synchronous access to SQL Server.
    """

    def __init__(
        self,
        connection: Connection,
        as_dict: bool = False,
        arraysize: int = 1,
    ) -> None:
        """
        Initialize cursor.

        Args:
            connection: Parent connection object.
            as_dict: If True, rows are returned as dictionaries.
            arraysize: Default number of rows to fetch with fetchmany().
        """
        self._connection = connection
        self._as_dict = as_dict
        self._arraysize = arraysize
        self._description: list[tuple] | None = None
        self._rownumber = 0
        self._rowcount = -1

    @property
    def connection(self) -> Connection:
        """Get the parent connection."""
        return self._connection

    @property
    def description(self) -> list[tuple] | None:
        """Get column descriptions (DB-API)."""
        return self._description

    @property
    def rowcount(self) -> int:
        """Get number of rows affected by last execute."""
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

    @property
    def lastrowid(self) -> int | None:
        """Get last inserted row ID (identity)."""
        # Execute SCOPE_IDENTITY() to get last identity value
        # This is a simplified implementation
        return None

    def _check_connection(self) -> TDSConnection:
        """Check that connection is valid and return TDS connection."""
        if self._connection is None:
            raise InterfaceError("Cursor is closed")
        if not self._connection.connected:
            raise InterfaceError("Connection is closed")
        return self._connection._tds_conn

    def execute(self, operation: str, params: Any = NoParams) -> Cursor:
        """
        Execute a SQL statement.

        Args:
            operation: SQL statement to execute.
            params: Parameters to substitute (optional).

        Returns:
            self for method chaining.
        """
        tds = self._check_connection()

        self._description = None
        self._rownumber = 0
        self._rowcount = -1

        try:
            query = format_query(operation, params)
            tds.execute_sql(query)

            # Get column descriptions
            self._description = tds.get_column_descriptions()
            self._rowcount = tds.rows_affected

            # Check for columns without names if as_dict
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

    def executemany(
        self,
        operation: str,
        seq_of_params: Sequence[Any],
    ) -> Cursor:
        """
        Execute a SQL statement multiple times with different parameters.

        Args:
            operation: SQL statement to execute.
            seq_of_params: Sequence of parameter sequences.

        Returns:
            self for method chaining.
        """
        tds = self._check_connection()

        self._description = None
        self._rowcount = 0

        for params in seq_of_params:
            self.execute(operation, params)
            if self._rowcount >= 0:
                self._rowcount += self._rowcount

        return self

    def fetchone(self) -> tuple | dict | None:
        """
        Fetch the next row.

        Returns:
            A row as tuple or dict, or None if no more rows.
        """
        tds = self._check_connection()

        if self._description is None:
            raise OperationalError("No query executed")

        row_format = ROW_FORMAT_DICT if self._as_dict else ROW_FORMAT_TUPLE
        try:
            row = tds.fetch_row(row_format)
        except Exception as e:
            raise OperationalError(f"Fetch failed: {e}")

        if row is None:
            self._rowcount = tds.rows_affected
            return None

        self._rownumber += 1
        return row

    def fetchmany(self, size: int | None = None) -> list[tuple | dict]:
        """
        Fetch multiple rows.

        Args:
            size: Number of rows to fetch (default: arraysize).

        Returns:
            List of rows.
        """
        if size is None:
            size = self._arraysize
        else:
            self._arraysize = size

        rows = []
        for _ in range(size):
            row = self.fetchone()
            if row is None:
                break
            rows.append(row)

        return rows

    def fetchall(self) -> list[tuple | dict]:
        """
        Fetch all remaining rows.

        Returns:
            List of rows.
        """
        rows = []
        while True:
            row = self.fetchone()
            if row is None:
                break
            rows.append(row)

        return rows

    def scroll(self, value: int, mode: str = "relative") -> None:
        """
        Scroll the cursor (limited support).

        Args:
            value: Number of rows to scroll.
            mode: 'relative' or 'absolute'.
        """
        # SQL Server doesn't support arbitrary cursor scrolling well
        # This is a no-op for forward-only cursors
        raise NotSupportedError("Cursor scrolling not supported")

    def close(self) -> None:
        """Close the cursor."""
        self._connection = None
        self._description = None

    def __iter__(self) -> Iterator[tuple | dict]:
        """Iterate over rows."""
        return self

    def __next__(self) -> tuple | dict:
        """Get next row for iteration."""
        row = self.fetchone()
        if row is None:
            raise StopIteration
        return row

    def __enter__(self) -> Cursor:
        """Context manager entry."""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        """Context manager exit."""
        self.close()

    def setinputsizes(self, sizes: Sequence[Any] | None = None) -> None:
        """Set input sizes (no-op for SQL Server)."""
        pass

    def setoutputsize(self, size: int, column: int = 0) -> None:
        """Set output size (no-op for SQL Server)."""
        pass

    def callproc(
        self,
        procname: str,
        parameters: Sequence[Any] | None = None,
    ) -> tuple:
        """
        Call a stored procedure.

        Args:
            procname: Name of the stored procedure.
            parameters: Parameters for the procedure.

        Returns:
            Tuple of output parameters.
        """
        # Build EXEC statement
        if parameters:
            param_str = ", ".join(
                format_param(p) for p in parameters
            )
            sql = f"EXEC {procname} {param_str}"
        else:
            sql = f"EXEC {procname}"

        self.execute(sql)
        return tuple()  # Return output parameters (simplified)

    def nextset(self) -> bool | None:
        """
        Move to the next result set.

        Returns:
            True if more results, None if no more results.
        """
        tds = self._check_connection()

        try:
            if tds.next_result():
                self._description = tds.get_column_descriptions()
                self._rownumber = 0
                return True
        except Exception as e:
            raise OperationalError(f"Failed to move to the next result set: {e}")

        return None


# Import NotSupportedError at the end to avoid circular import
from apymssql.exceptions import NotSupportedError
