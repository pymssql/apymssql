"""
Integration tests for asynchronous connection.
"""

import asyncio
import time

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


@pytest.fixture
async def async_conns():
    """Create several async connections for testing."""
    import apymssql

    conns = [
        await apymssql.async_connect(
            server=MSSQL_HOST,
            port=MSSQL_PORT,
            user=MSSQL_USER,
            password=MSSQL_PASSWORD,
            database=MSSQL_DATABASE,
        )
        for _ in range(5)
    ]
    yield conns
    for conn in conns:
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

    @pytest.mark.asyncio
    async def test_async_parallel_waits(self, async_conns):
        """Test that queries run in parallel and do not stop the event loop."""
        async def wait(conn):
            cursor = await conn.cursor()
            await cursor.execute("WAITFOR DELAY '00:00:00.500'")

        start = time.perf_counter()
        queries = asyncio.gather(*[wait(conn) for conn in async_conns])
        await asyncio.sleep(0.1)
        slept = time.perf_counter() - start
        await queries
        elapsed = time.perf_counter() - start

        assert slept < 0.4
        assert elapsed < 1.5  # 2.5 s one after another

    @pytest.mark.asyncio
    async def test_async_connections_are_independent(self, async_conns):
        """Test rows and errors of connections that run at the same time."""
        import apymssql

        async def query(index, conn):
            cursor = await conn.cursor()
            for _ in range(20):
                await cursor.execute(
                    "SELECT number + %d FROM master..spt_values "
                    "WHERE type = 'P' AND number < 1000 ORDER BY number",
                    (index * 10000,),
                )
                rows = await cursor.fetchall()
                assert rows == [(index * 10000 + number,) for number in range(1000)]

                await cursor.execute(f"""
                    SELECT CASE WHEN number < 1500 THEN 0 ELSE CAST('bad{index}' AS INT) END
                    FROM master..spt_values WHERE type = 'P' ORDER BY number
                """)
                with pytest.raises(apymssql.OperationalError, match=f"'bad{index}'"):
                    await cursor.fetchall()

        await asyncio.gather(*[query(*item) for item in enumerate(async_conns)])
