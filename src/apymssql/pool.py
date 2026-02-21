"""
Asynchronous connection pool for apymssql.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import Any, AsyncGenerator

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
        }
        
        self._min_size = min_size
        self._max_size = max_size
        self._pool: asyncio.Queue[AsyncConnection] = asyncio.Queue()
        self._size = 0
        self._lock = asyncio.Lock()
        self._closed = False
    
    async def _create_connection(self) -> AsyncConnection:
        """Create a new connection."""
        conn = AsyncConnection(**self._conn_params)
        await conn._connect()
        return conn
    
    async def initialize(self) -> None:
        """Initialize the pool with minimum connections."""
        for _ in range(self._min_size):
            conn = await self._create_connection()
            await self._pool.put(conn)
            self._size += 1
    
    async def acquire(self) -> AsyncConnection:
        """
        Acquire a connection from the pool.
        
        Returns:
            AsyncConnection instance.
        """
        if self._closed:
            raise RuntimeError("Pool is closed")
        
        async with self._lock:
            # Try to get from pool
            try:
                conn = self._pool.get_nowait()
                if conn.connected:
                    return conn
                # Connection is dead, create new one
                self._size -= 1
            except asyncio.QueueEmpty:
                pass
            
            # Create new if under max
            if self._size < self._max_size:
                conn = await self._create_connection()
                self._size += 1
                return conn
        
        # Wait for available connection
        conn = await self._pool.get()
        if not conn.connected:
            # Reconnect dead connection
            await conn._connect()
        return conn
    
    async def release(self, conn: AsyncConnection) -> None:
        """
        Release a connection back to the pool.
        
        Args:
            conn: Connection to release.
        """
        if self._closed:
            await conn.close()
            return
        
        if conn.connected:
            await self._pool.put(conn)
        else:
            async with self._lock:
                self._size -= 1
    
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
        """Close all connections in the pool."""
        self._closed = True
        
        while not self._pool.empty():
            conn = await self._pool.get()
            await conn.close()
        
        self._size = 0
    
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
        return self._pool.qsize()
    
    @property
    def closed(self) -> bool:
        """Check if pool is closed."""
        return self._closed
    
    async def execute(
        self,
        operation: str,
        params: Any = None,
    ) -> Any:
        """
        Execute a query using a pooled connection.
        
        Args:
            operation: SQL statement.
            params: Query parameters.
            
        Returns:
            Query result.
        """
        async with self.connection() as conn:
            async with await conn.cursor() as cursor:
                await cursor.execute(operation, params)
                return await cursor.fetchall()
    
    async def fetchone(
        self,
        operation: str,
        params: Any = None,
    ) -> tuple | dict | None:
        """
        Execute a query and fetch one row.
        
        Args:
            operation: SQL statement.
            params: Query parameters.
            
        Returns:
            Single row or None.
        """
        async with self.connection() as conn:
            async with await conn.cursor() as cursor:
                await cursor.execute(operation, params)
                return await cursor.fetchone()
    
    async def fetchall(
        self,
        operation: str,
        params: Any = None,
    ) -> list[tuple | dict]:
        """
        Execute a query and fetch all rows.
        
        Args:
            operation: SQL statement.
            params: Query parameters.
            
        Returns:
            List of rows.
        """
        async with self.connection() as conn:
            async with await conn.cursor() as cursor:
                await cursor.execute(operation, params)
                return await cursor.fetchall()
    
    async def fetchval(
        self,
        operation: str,
        params: Any = None,
        column: int = 0,
    ) -> Any:
        """
        Execute a query and fetch a single value.
        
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
