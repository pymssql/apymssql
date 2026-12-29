"""Cases that failed in the first test run of February 2026: values, cursors, transactions."""

import datetime
from decimal import Decimal

import pytest

import apymssql


@pytest.fixture
def params(pytestconfig):
    """Connection parameters of the test server."""
    option = pytestconfig.getoption
    return {
        "server": option("apymssql_server"),
        "port": option("apymssql_port"),
        "user": option("apymssql_username"),
        "password": option("apymssql_password"),
        "database": "tempdb",
    }


@pytest.fixture
def conn(params):
    connection = apymssql.connect(**params)
    yield connection
    connection.close()


PERSONS = [(1, "Ann"), (2, "Bob"), (3, "Cé日")]


@pytest.fixture
def cursor(conn):
    """A cursor of a connection with the table #persons."""
    cur = conn.cursor()
    cur.execute("CREATE TABLE #persons (id int, name nvarchar(50))")
    cur.executemany("INSERT INTO #persons VALUES (%s, %s)", PERSONS)
    conn.commit()
    return cur


# Values

DATETIME = datetime.datetime
known_failure = pytest.mark.xfail(
    strict=True, raises=apymssql.OperationalError,
    reason="The server does not convert text with 6 decimals to DATETIME",
)


@pytest.mark.parametrize("sql_type, value", [
    pytest.param("datetime", DATETIME(1753, 1, 1), id="datetime-min"),
    pytest.param("datetime", DATETIME(9999, 12, 31, 23, 59, 59, 997000), id="datetime-max",
                 marks=known_failure),
    pytest.param("datetime", DATETIME(2024, 5, 6, 7, 8, 9, 123000), id="datetime",
                 marks=known_failure),
    pytest.param("date", datetime.date(1, 1, 1), id="date-min"),
    pytest.param("time(7)", datetime.time(0, 0), id="time-min"),
    pytest.param("time(7)", datetime.time(23, 59, 59, 999999), id="time-max"),
    pytest.param("time(7)", datetime.time(12, 34, 56, 789012), id="time"),
    pytest.param("datetime2", DATETIME(1, 1, 1), id="datetime2-min"),
    pytest.param("datetime2", DATETIME(9999, 12, 31, 23, 59, 59, 999999), id="datetime2-max"),
    pytest.param("datetime2", DATETIME(2024, 5, 6, 7, 8, 9, 123456), id="datetime2"),
    pytest.param("datetime2(6)", DATETIME(2024, 1, 1, 0, 0, 0, 1), id="datetime2-microsecond"),
    pytest.param("nvarchar(50)", "héllo 日本語", id="nvarchar"),
    pytest.param("nvarchar(max)", "日" * 5000, id="nvarchar-max"),
    pytest.param("text", "x" * 10000, id="text"),
    pytest.param("ntext", "é日" * 3000, id="ntext"),
    pytest.param("money", Decimal("1234.5678"), id="money"),
    pytest.param("money", Decimal("-922337203685477.5808"), id="money-min"),
])
def test_insert_and_select(cursor, sql_type, value):
    cursor.execute(f"CREATE TABLE #value (a {sql_type})")
    cursor.execute("INSERT INTO #value VALUES (%s)", (value,))
    cursor.execute("SELECT a FROM #value")
    row = cursor.fetchone()
    assert row == (value,)
    assert type(row[0]) is type(value)


def test_current_datetime(cursor):
    cursor.execute("SELECT GETDATE(), SYSDATETIME()")
    old_type, new_type = cursor.fetchone()
    assert abs(old_type - new_type) < datetime.timedelta(seconds=5)


# Cursors

def test_description_after_insert(cursor):
    cursor.execute("SELECT 1")
    cursor.execute("INSERT INTO #persons VALUES (4, 'Dan')")
    assert cursor.description is None


def test_description_belongs_to_its_cursor(conn, cursor):
    cursor.execute("SELECT id FROM #persons")
    cursor.fetchall()
    other = conn.cursor()
    other.execute("SELECT name FROM #persons")
    assert cursor.description[0][0] == "id"
    assert other.description[0][0] == "name"


def test_fetchone(cursor):
    cursor.execute("SELECT * FROM #persons ORDER BY id")
    assert [cursor.fetchone() for _ in range(4)] == [*PERSONS, None]


def test_fetchmany(cursor):
    cursor.execute("SELECT id FROM #persons ORDER BY id")
    assert cursor.fetchmany(2) == [(1,), (2,)]
    assert cursor.fetchmany(2) == [(3,)]
    assert cursor.fetchmany(2) == []


def test_insert_rowcount(cursor):
    cursor.execute("INSERT INTO #persons VALUES (4, 'Dan'), (5, 'Eve')")
    assert cursor.rowcount == 2


def test_delete_rowcount(cursor):
    cursor.execute("DELETE FROM #persons WHERE id < 3")
    assert cursor.rowcount == 2


def test_update_rowcount(cursor):
    cursor.execute("UPDATE #persons SET name = 'x'")
    assert cursor.rowcount == 3


def test_as_dict(conn, cursor):
    dict_cursor = conn.cursor(as_dict=True)
    dict_cursor.execute("SELECT * FROM #persons WHERE id = 1")
    assert dict_cursor.fetchall() == [{"id": 1, "name": "Ann"}]


def test_as_dict_without_column_name(conn):
    with pytest.raises(apymssql.ColumnsWithoutNamesError):
        conn.cursor(as_dict=True).execute("SELECT 1")


def test_several_columns(cursor):
    cursor.execute("SELECT 1 AS a, N'b' AS b, 1.5 AS c, NULL AS d")
    assert cursor.fetchone() == (1, "b", Decimal("1.5"), None)


def test_several_selects(cursor):
    cursor.execute("SELECT 1; SELECT 2, 3; SELECT 'x'")
    results = [cursor.fetchall()]
    while cursor.nextset():
        results.append(cursor.fetchall())
    assert results == [[(1,)], [(2, 3)], [("x",)]]


# Errors, transactions, connections

def test_divide_by_zero_in_a_procedure(cursor):
    cursor.execute("CREATE PROCEDURE #divide AS SELECT 1 / 0")
    with pytest.raises(apymssql.OperationalError, match="zero"):
        cursor.execute("EXEC #divide")
        cursor.fetchall()


def test_rollback_after_an_error(conn, cursor):
    cursor.execute("INSERT INTO #persons VALUES (4, 'Dan')")
    with pytest.raises(apymssql.OperationalError):
        cursor.execute("INSERT INTO #persons VALUES ('not a number', 'Eve')")
    conn.rollback()
    cursor.execute("SELECT * FROM #persons ORDER BY id")
    assert cursor.fetchall() == PERSONS


def test_temporary_table_of_another_connection(params, cursor):
    other = apymssql.connect(**params)
    try:
        with pytest.raises(apymssql.OperationalError, match="#persons"):
            other.cursor().execute("SELECT * FROM #persons")
    finally:
        other.close()
