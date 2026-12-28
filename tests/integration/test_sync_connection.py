"""
Integration tests for synchronous connection.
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

    @pytest.mark.parametrize("fetch", [
        lambda cursor: list(iter(cursor.fetchone, None)),
        lambda cursor: cursor.fetchmany(2000),
        lambda cursor: cursor.fetchall(),
    ], ids=["fetchone", "fetchmany", "fetchall"])
    def test_error_in_later_row(self, sync_conn, fetch):
        """Test that an error after the first rows is raised."""
        import apymssql

        cursor = sync_conn.cursor()
        cursor.execute("""
            SELECT CASE WHEN number < 1500 THEN number ELSE CAST('bad' AS INT) END
            FROM master..spt_values WHERE type = 'P' ORDER BY number
        """)
        with pytest.raises(apymssql.OperationalError, match="'bad'"):
            fetch(cursor)

        # The connection can be used again
        cursor.execute("SELECT 1")
        assert cursor.fetchall() == [(1,)]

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
