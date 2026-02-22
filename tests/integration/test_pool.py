"""
Integration tests for connection pool.
"""

import pytest

# Test connection parameters
MSSQL_HOST = "localhost"
MSSQL_PORT = 1433
MSSQL_USER = "sa"
MSSQL_PASSWORD = "sqlServerPassw0rd"
MSSQL_DATABASE = "master"


class TestConnectionPool:
    """Test connection pool."""

    @pytest.mark.asyncio
    async def test_pool_basic(self):
        """Test basic pool operations."""
        import apymssql

        pool = apymssql.create_pool(
            server=MSSQL_HOST,
            port=MSSQL_PORT,
            user=MSSQL_USER,
            password=MSSQL_PASSWORD,
            database=MSSQL_DATABASE,
            min_size=1,
            max_size=3,
        )

        await pool.initialize()

        assert pool.size == 1
        assert pool.available == 1

        await pool.close()

    @pytest.mark.asyncio
    async def test_pool_execute(self):
        """Test pool execute."""
        import apymssql

        async with apymssql.create_pool(
            server=MSSQL_HOST,
            port=MSSQL_PORT,
            user=MSSQL_USER,
            password=MSSQL_PASSWORD,
            database=MSSQL_DATABASE,
            min_size=1,
            max_size=3,
        ) as pool:
            rows = await pool.fetchall("SELECT 1 AS value")
            assert len(rows) == 1
            assert rows[0][0] == 1

    @pytest.mark.asyncio
    async def test_pool_fetchone(self):
        """Test pool fetchone."""
        import apymssql

        async with apymssql.create_pool(
            server=MSSQL_HOST,
            port=MSSQL_PORT,
            user=MSSQL_USER,
            password=MSSQL_PASSWORD,
            database=MSSQL_DATABASE,
            min_size=1,
            max_size=3,
        ) as pool:
            row = await pool.fetchone("SELECT 42 AS answer")
            assert row[0] == 42

    @pytest.mark.asyncio
    async def test_pool_fetchval(self):
        """Test pool fetchval."""
        import apymssql

        async with apymssql.create_pool(
            server=MSSQL_HOST,
            port=MSSQL_PORT,
            user=MSSQL_USER,
            password=MSSQL_PASSWORD,
            database=MSSQL_DATABASE,
            min_size=1,
            max_size=3,
        ) as pool:
            value = await pool.fetchval("SELECT 'hello' AS greeting")
            assert value == "hello"

    @pytest.mark.asyncio
    async def test_pool_concurrent(self):
        """Test concurrent pool usage."""
        import apymssql
        import asyncio

        async with apymssql.create_pool(
            server=MSSQL_HOST,
            port=MSSQL_PORT,
            user=MSSQL_USER,
            password=MSSQL_PASSWORD,
            database=MSSQL_DATABASE,
            min_size=2,
            max_size=5,
        ) as pool:

            async def query(i):
                return await pool.fetchval(f"SELECT {i}")

            results = await asyncio.gather(*[query(i) for i in range(10)])

            assert results == list(range(10))
