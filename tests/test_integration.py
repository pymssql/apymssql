"""
Integration tests for apymssql against real MSSQL server.
"""

import pytest

# Test connection parameters
MSSQL_HOST = "localhost"
MSSQL_PORT = 1433
MSSQL_USER = "sa"
MSSQL_PASSWORD = "sqlServerPassw0rd"
MSSQL_DATABASE = "master"


@pytest.fixture
def sync_conn():
    """Create a sync connection for testing."""
    import apymssql
    
    conn = apymssql.connect(
        server=MSSQL_HOST,
        port=MSSQL_PORT,
        user=MSSQL_USER,
        password=MSSQL_PASSWORD,
        database=MSSQL_DATABASE,
    )
    yield conn
    conn.close()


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


class TestSyncConnection:
    """Test synchronous connection."""
    
    def test_connect(self):
        """Test basic connection."""
        import apymssql
        
        conn = apymssql.connect(
            server=MSSQL_HOST,
            port=MSSQL_PORT,
            user=MSSQL_USER,
            password=MSSQL_PASSWORD,
            database=MSSQL_DATABASE,
        )
        
        assert conn.connected
        conn.close()
    
    def test_select_version(self, sync_conn):
        """Test SELECT @@VERSION."""
        cursor = sync_conn.cursor()
        cursor.execute("SELECT @@VERSION")
        row = cursor.fetchone()
        
        assert row is not None
        assert len(row) == 1
        assert "SQL Server" in row[0] or "Microsoft" in row[0]
    
    def test_select_one(self, sync_conn):
        """Test SELECT 1."""
        cursor = sync_conn.cursor()
        cursor.execute("SELECT 1 AS value")
        row = cursor.fetchone()
        
        assert row is not None
        assert row[0] == 1
    
    def test_select_with_params(self, sync_conn):
        """Test parameterized query."""
        cursor = sync_conn.cursor()
        cursor.execute("SELECT %s AS a, %s AS b", (1, "test"))
        row = cursor.fetchone()
        
        assert row is not None
        assert row[0] == 1
        assert row[1] == "test"
    
    def test_fetchall(self, sync_conn):
        """Test fetchall."""
        cursor = sync_conn.cursor()
        cursor.execute("SELECT number FROM master..spt_values WHERE type = 'P' AND number < 5")
        rows = cursor.fetchall()
        
        assert len(rows) == 5
        assert [r[0] for r in rows] == [0, 1, 2, 3, 4]
    
    def test_fetchmany(self, sync_conn):
        """Test fetchmany."""
        cursor = sync_conn.cursor()
        cursor.execute("SELECT number FROM master..spt_values WHERE type = 'P' AND number < 10")
        
        rows = cursor.fetchmany(3)
        assert len(rows) == 3
        
        rows2 = cursor.fetchmany(3)
        assert len(rows2) == 3
        
        rows3 = cursor.fetchmany(10)
        assert len(rows3) == 4  # 10 - 3 - 3 = 4
    
    def test_as_dict(self):
        """Test dict result format."""
        import apymssql
        
        conn = apymssql.connect(
            server=MSSQL_HOST,
            port=MSSQL_PORT,
            user=MSSQL_USER,
            password=MSSQL_PASSWORD,
            database=MSSQL_DATABASE,
            as_dict=True,
        )
        
        cursor = conn.cursor()
        cursor.execute("SELECT 1 AS id, 'test' AS name")
        row = cursor.fetchone()
        
        assert isinstance(row, dict)
        assert row["id"] == 1
        assert row["name"] == "test"
        
        conn.close()
    
    def test_context_manager(self):
        """Test context manager."""
        import apymssql
        
        with apymssql.connect(
            server=MSSQL_HOST,
            port=MSSQL_PORT,
            user=MSSQL_USER,
            password=MSSQL_PASSWORD,
            database=MSSQL_DATABASE,
        ) as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT 1")
            row = cursor.fetchone()
            assert row[0] == 1
    
    def test_create_table_and_insert(self, sync_conn):
        """Test CREATE TABLE, INSERT, SELECT."""
        cursor = sync_conn.cursor()
        
        # Create table
        cursor.execute("""
            IF OBJECT_ID('tempdb..#test_table') IS NOT NULL
                DROP TABLE #test_table
            CREATE TABLE #test_table (
                id INT PRIMARY KEY,
                name NVARCHAR(100),
                created_at DATETIME DEFAULT GETDATE()
            )
        """)
        
        # Insert
        cursor.execute("INSERT INTO #test_table (id, name) VALUES (1, 'Alice')")
        cursor.execute("INSERT INTO #test_table (id, name) VALUES (2, 'Bob')")
        
        # Select
        cursor.execute("SELECT id, name FROM #test_table ORDER BY id")
        rows = cursor.fetchall()
        
        assert len(rows) == 2
        assert rows[0][0] == 1
        assert rows[0][1] == "Alice"
        assert rows[1][0] == 2
        assert rows[1][1] == "Bob"
    
    def test_transaction_commit(self, sync_conn):
        """Test transaction commit."""
        cursor = sync_conn.cursor()
        
        # Create table
        cursor.execute("""
            IF OBJECT_ID('tempdb..#test_txn') IS NOT NULL
                DROP TABLE #test_txn
            CREATE TABLE #test_txn (id INT, value NVARCHAR(50))
        """)
        
        # Insert and commit
        cursor.execute("INSERT INTO #test_txn VALUES (1, 'committed')")
        sync_conn.commit()
        
        # Verify
        cursor.execute("SELECT COUNT(*) FROM #test_txn")
        assert cursor.fetchone()[0] == 1
    
    def test_transaction_rollback(self, sync_conn):
        """Test transaction rollback."""
        cursor = sync_conn.cursor()
        
        # Create table
        cursor.execute("""
            IF OBJECT_ID('tempdb..#test_rollback') IS NOT NULL
                DROP TABLE #test_rollback
            CREATE TABLE #test_rollback (id INT, value NVARCHAR(50))
        """)
        sync_conn.commit()
        
        # Insert
        cursor.execute("INSERT INTO #test_rollback VALUES (1, 'will be rolled back')")
        
        # Rollback
        sync_conn.rollback()
        
        # Verify
        cursor.execute("SELECT COUNT(*) FROM #test_rollback")
        assert cursor.fetchone()[0] == 0
    
    def test_stored_procedure(self, sync_conn):
        """Test stored procedure call."""
        cursor = sync_conn.cursor()
        
        # Simple stored procedure
        cursor.execute("EXEC sp_who2")
        rows = cursor.fetchall()
        
        # Should return active processes
        assert len(rows) > 0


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


class TestDataTypes:
    """Test various data types."""
    
    def test_int_types(self, sync_conn):
        """Test integer types."""
        cursor = sync_conn.cursor()
        cursor.execute("""
            SELECT 
                CAST(255 AS TINYINT) AS tinyint_val,
                CAST(-32768 AS SMALLINT) AS smallint_val,
                CAST(2147483647 AS INT) AS int_val,
                CAST(9223372036854775807 AS BIGINT) AS bigint_val
        """)
        row = cursor.fetchone()
        
        assert row[0] == 255
        assert row[1] == -32768
        assert row[2] == 2147483647
        assert row[3] == 9223372036854775807
    
    def test_float_types(self, sync_conn):
        """Test float types."""
        cursor = sync_conn.cursor()
        cursor.execute("""
            SELECT 
                CAST(3.14159 AS FLOAT) AS float_val,
                CAST(2.718 AS REAL) AS real_val
        """)
        row = cursor.fetchone()
        
        assert abs(row[0] - 3.14159) < 0.0001
        assert abs(row[1] - 2.718) < 0.001
    
    def test_string_types(self, sync_conn):
        """Test string types."""
        cursor = sync_conn.cursor()
        cursor.execute("""
            SELECT 
                CAST('hello' AS VARCHAR(10)) AS varchar_val,
                CAST('world' AS NVARCHAR(10)) AS nvarchar_val,
                CAST('text data' AS TEXT) AS text_val
        """)
        row = cursor.fetchone()
        
        assert row[0] == "hello"
        assert row[1] == "world"
        assert "text" in row[2]
    
    def test_datetime_types(self, sync_conn):
        """Test datetime types."""
        import datetime
        
        cursor = sync_conn.cursor()
        cursor.execute("""
            SELECT 
                CAST('2024-01-15' AS DATE) AS date_val,
                CAST('2024-01-15 10:30:45' AS DATETIME) AS datetime_val
        """)
        row = cursor.fetchone()
        
        assert row[0] == datetime.date(2024, 1, 15)
        assert isinstance(row[1], datetime.datetime)
    
    def test_binary_type(self, sync_conn):
        """Test binary type."""
        cursor = sync_conn.cursor()
        cursor.execute("SELECT CAST(0x0102030405 AS VARBINARY(10)) AS bin_val")
        row = cursor.fetchone()
        
        assert row[0] == b'\x01\x02\x03\x04\x05'
    
    def test_null_values(self, sync_conn):
        """Test NULL handling."""
        cursor = sync_conn.cursor()
        cursor.execute("SELECT NULL AS null_val, 1 AS int_val")
        row = cursor.fetchone()
        
        assert row[0] is None
        assert row[1] == 1
    
    def test_decimal_type(self, sync_conn):
        """Test DECIMAL type."""
        from decimal import Decimal
        
        cursor = sync_conn.cursor()
        cursor.execute("SELECT CAST('123.45' AS DECIMAL(10,2)) AS dec_val")
        row = cursor.fetchone()
        
        assert isinstance(row[0], Decimal)
        assert row[0] == Decimal("123.45")
