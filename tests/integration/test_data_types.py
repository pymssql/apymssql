"""
Integration tests for data types.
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

    def test_datetime_precision(self, sync_conn):
        """Test that date and time values keep the hour, fractions and time zone."""
        from datetime import date, datetime, time, timedelta, timezone

        cursor = sync_conn.cursor()
        cursor.execute("""
            SELECT
                CAST('2024-02-29T15:04:05.997' AS DATETIME),
                CAST('2024-02-29T15:04:05.1234567' AS DATETIME2),
                CAST('2024-02-29T15:04:00' AS SMALLDATETIME),
                CAST('0001-01-01' AS DATE),
                CAST('15:04:05.1234567' AS TIME),
                CAST('2024-02-29T15:04:05.1234567-05:30' AS DATETIMEOFFSET)
        """)

        assert cursor.fetchone() == (
            datetime(2024, 2, 29, 15, 4, 5, 997000),
            datetime(2024, 2, 29, 15, 4, 5, 123456),
            datetime(2024, 2, 29, 15, 4),
            date(1, 1, 1),
            time(15, 4, 5, 123456),
            datetime(2024, 2, 29, 15, 4, 5, 123456,
                     timezone(-timedelta(hours=5, minutes=30))),
        )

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

    def test_empty_values(self, sync_conn):
        """Test that empty strings and binary values are not NULL."""
        cursor = sync_conn.cursor()
        cursor.execute("""
            SELECT
                CAST('' AS VARCHAR(5)), CAST('' AS NVARCHAR(MAX)), CAST('' AS TEXT),
                CAST(0x AS VARBINARY(5)), CAST(0x AS VARBINARY(MAX)), CAST(0x AS IMAGE),
                CAST(NULL AS VARCHAR(5)), CAST(NULL AS VARBINARY(MAX))
        """)

        assert cursor.fetchone() == ("", "", "", b"", b"", b"", None, None)

    def test_decimal_type(self, sync_conn):
        """Test DECIMAL type."""
        from decimal import Decimal

        cursor = sync_conn.cursor()
        cursor.execute("SELECT CAST('123.45' AS DECIMAL(10,2)) AS dec_val")
        row = cursor.fetchone()

        assert isinstance(row[0], Decimal)
        assert row[0] == Decimal("123.45")
