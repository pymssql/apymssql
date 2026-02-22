"""
Integration tests for asynchronous connection.
"""

import pytest

# Test connection parameters
MSSQL_HOST = "localhost"
MSSQL_PORT = 1433
MSSQL_USER = "sa"
MSSQL_PASSWORD = "sqlServerPassw0rd"
MSSQL_DATABASE = "master"


@pytest.fixture
async def async_conn():
    """Create an async connection for testing."""
    import apymssql
    
    conn = await apymssql.async_connect(
        server=MSSQL_HOST,
        port=MSSQL_PORT,
        user=MSSQL_USER,
        password=MSSQL_PASSWORD,
        database=MSSQL_DATABASE,
    )
    yield conn
    await conn.close()


class TestAsyncConnection:
    """Test asynchronous connection."""

    @pytest.mark.asyncio
    async def test_async_connect(self):
        """Test async connection."""
        import apymssql

        conn = await apymssql.async_connect(
            server=MSSQL_HOST,
            port=MSSQL_PORT,
            user=MSSQL_USER,
            password=MSSQL_PASSWORD,
            database=MSSQL_DATABASE,
        )

        assert conn.connected
        await conn.close()

    @pytest.mark.asyncio
    async def test_async_select(self, async_conn):
        """Test async SELECT."""
        cursor = await async_conn.cursor()
        await cursor.execute("SELECT 1 AS value")
        row = await cursor.fetchone()

        assert row is not None
        assert row[0] == 1

    @pytest.mark.asyncio
    async def test_async_fetchall(self, async_conn):
        """Test async fetchall."""
        cursor = await async_conn.cursor()
        await cursor.execute(
            "SELECT number FROM master..spt_values WHERE type = 'P' AND number < 5"
        )
        rows = await cursor.fetchall()

        assert len(rows) == 5

    @pytest.mark.asyncio
    async def test_async_context_manager(self):
        """Test async context manager."""
        import apymssql

        async with await apymssql.async_connect(
            server=MSSQL_HOST,
            port=MSSQL_PORT,
            user=MSSQL_USER,
            password=MSSQL_PASSWORD,
            database=MSSQL_DATABASE,
        ) as conn:
            cursor = await conn.cursor()
            await cursor.execute("SELECT 1")
            row = await cursor.fetchone()
            assert row[0] == 1

    @pytest.mark.asyncio
    async def test_async_iteration(self, async_conn):
        """Test async iteration over rows."""
        cursor = await async_conn.cursor()
        await cursor.execute(
            "SELECT number FROM master..spt_values WHERE type = 'P' AND number < 3"
        )

        rows = []
        async for row in cursor:
            rows.append(row)

        assert len(rows) == 3
