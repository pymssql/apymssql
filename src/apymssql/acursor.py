"""
Asynchronous Cursor implementation for apymssql.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, AsyncIterator, Sequence

from apymssql._tds import ROW_FORMAT_DICT, ROW_FORMAT_TUPLE
from apymssql.exceptions import (
    ColumnsWithoutNamesError,
    InterfaceError,
    OperationalError,
    ProgrammingError,
)
from apymssql.types import NoParams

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
    
    def _format_query(self, operation: str, params: Any) -> bytes:
        """Format query with parameters."""
        if params is NoParams or params is None:
            return operation.encode('utf-8')
        
        if isinstance(params, (list, tuple)):
            formatted = operation % tuple(self._format_param(p) for p in params)
        elif isinstance(params, dict):
            formatted = operation % {
                k: self._format_param(v) for k, v in params.items()
            }
        else:
            raise ProgrammingError(f"Invalid parameter type: {type(params)}")
        
        return formatted.encode('utf-8')
    
    def _format_param(self, value: Any) -> str:
        """Format a single parameter value for SQL."""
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
        if isinstance(value, bytearray):
            return f"0x{value.hex()}"
        
        import datetime
        if isinstance(value, datetime.datetime):
            return f"'{value.isoformat()}'"
        if isinstance(value, datetime.date):
            return f"'{value.isoformat()}'"
        if isinstance(value, datetime.time):
            return f"'{value.isoformat()}'"
        
        from decimal import Decimal
        if isinstance(value, Decimal):
            return str(value)
        
        import uuid
        if isinstance(value, uuid.UUID):
            return f"'{str(value)}'"
        
        escaped = str(value).replace("'", "''")
        return f"'{escaped}'"
    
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
        
        try:
            query = self._format_query(operation, params)
            await tds.execute_sql_async(query)
            
            self._description = tds.get_column_descriptions()
            self._rowcount = tds.rows_affected
            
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
        conn = self._check_connection()
        tds = await conn._get_tds_connection()
        
        if self._description is None:
            raise OperationalError("No query executed")
        
        row_format = ROW_FORMAT_DICT if self._as_dict else ROW_FORMAT_TUPLE
        row = tds.fetch_row(row_format)
        
        if row is None:
            self._rowcount = tds.rows_affected
            return None
        
        self._rownumber += 1
        return row
    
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
        
        rows = []
        for _ in range(size):
            row = await self.fetchone()
            if row is None:
                break
            rows.append(row)
        
        return rows
    
    async def fetchall(self) -> list[tuple | dict]:
        """
        Fetch all remaining rows asynchronously.
        
        Returns:
            List of rows.
        """
        rows = []
        while True:
            row = await self.fetchone()
            if row is None:
                break
            rows.append(row)
        
        return rows
    
    def close(self) -> None:
        """Close the cursor."""
        self._connection = None
        self._description = None
    
    async def __aiter__(self) -> AsyncIterator[tuple | dict]:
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
                self._format_param(p) for p in parameters
            )
            sql = f"EXEC {procname} {param_str}"
        else:
            sql = f"EXEC {procname}"
        
        await self.execute(sql)
        return tuple()
    
    async def nextset(self) -> bool | None:
        """Move to next result set."""
        conn = self._check_connection()
        tds = await conn._get_tds_connection()
        
        if tds.next_result():
            self._description = tds.get_column_descriptions()
            self._rownumber = 0
            return True
        
        return None
