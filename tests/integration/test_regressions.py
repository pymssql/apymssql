"""Regression tests for bugs found after commit f4e44f0."""

import asyncio
import datetime
import gc
import re
import signal
import threading
import time
import uuid
import weakref
from decimal import Context, Decimal

import pytest

import apymssql
from apymssql.aconnection import AsyncConnection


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


ASYNC_OPTIONS = {
    "async": {},
    "async-0": {"read_ahead_count": 0},
    "async-1": {"read_ahead_count": 1},
    "async-all": {"read_ahead_count": 10**9},
}


@pytest.fixture(params=["sync", *ASYNC_OPTIONS])
async def run(request, params):
    """Call cursor methods the same way for a sync and an async connection."""
    if request.param == "sync":
        conn = apymssql.connect(**params)
        cursor = conn.cursor()
    else:
        conn = await apymssql.async_connect(**params, **ASYNC_OPTIONS[request.param])
        cursor = await conn.cursor()

    async def call(name, *args, target=cursor):
        result = getattr(target, name)(*args)
        return await result if asyncio.iscoroutine(result) else result

    call.conn = conn
    call.cursor = cursor
    yield call
    await call("close", target=conn)


def value(params, sql, **options):
    """Return the first value of a query on a new connection."""
    conn = apymssql.connect(**{**params, **options})
    try:
        cursor = conn.cursor()
        cursor.execute(sql)
        return cursor.fetchone()[0]
    finally:
        conn.close()


# Connections

@pytest.mark.parametrize("encryption, encrypted", [("off", "FALSE"), ("require", "TRUE")])
def test_encryption(params, encryption, encrypted):
    sql = "SELECT encrypt_option FROM sys.dm_exec_connections WHERE session_id = @@SPID"
    assert value(params, sql, encryption=encryption) == encrypted


@pytest.mark.parametrize("option", [{"encryption": "required"}, {"tds_version": "4.2"}])
async def test_unknown_option_is_an_error(params, option):
    with pytest.raises(apymssql.InterfaceError):
        apymssql.connect(**params, **option)
    with pytest.raises(apymssql.InterfaceError):
        await apymssql.async_connect(**params, **option)


@pytest.mark.parametrize("version", ["7.1", "7.2", "7.3", "7.4"])
def test_tds_version(params, version):
    conn = apymssql.connect(**params, tds_version=version)
    try:
        assert conn.tds_version == tuple(map(int, version.split(".")))
    finally:
        conn.close()


def test_session_settings(params):
    assert value(params, "SELECT @@TEXTSIZE") == 2147483647
    assert value(params, "SELECT REPLICATE(CAST('x' AS VARCHAR(MAX)), 100000)") == "x" * 100000
    # ANSI_WARNINGS, ANSI_PADDING, ANSI_NULLS, QUOTED_IDENTIFIER, ANSI_NULL_DFLT_ON,
    # CONCAT_NULL_YIELDS_NULL
    options = 8 | 16 | 32 | 256 | 1024 | 4096
    assert value(params, "SELECT @@OPTIONS") & options == options


async def test_closed_async_connection_stays_closed(params):
    conn = await apymssql.async_connect(**params)
    cursor = await conn.cursor()
    await conn.close()
    with pytest.raises(apymssql.InterfaceError):
        await cursor.execute("SELECT 1")
    assert not conn.connected


async def test_async_with_uses_the_open_connection(params):
    conn = await apymssql.async_connect(**params)
    cursor = await conn.cursor()
    await cursor.execute("SELECT @@SPID")
    session = await cursor.fetchone()
    async with conn:
        await cursor.execute("SELECT @@SPID")
        assert await cursor.fetchone() == session


def test_dbversion():
    assert re.search(r"\d+\.\d+", apymssql.get_dbversion())


def test_shutdown_keeps_open_connections(params):
    from apymssql import _tds

    conn = apymssql.connect(**params)
    try:
        with pytest.raises(RuntimeError):
            _tds.shutdown()
        cursor = conn.cursor()
        cursor.execute("SELECT 1")
        assert cursor.fetchall() == [(1,)]
    finally:
        conn.close()


def test_query_timeout_of_one_connection(params):
    patient = apymssql.connect(**params)
    hasty = apymssql.connect(**params, timeout=1)
    try:
        cursor = patient.cursor()
        cursor.execute("WAITFOR DELAY '00:00:02'; SELECT 1")
        assert cursor.fetchall() == [(1,)]
        start = time.perf_counter()
        with pytest.raises(apymssql.OperationalError):
            hasty.cursor().execute("WAITFOR DELAY '00:00:05'")
        assert time.perf_counter() - start < 4
    finally:
        patient.close()
        hasty.close()


async def test_close_while_connecting(params):
    conn = apymssql.AsyncConnection(**params)
    query = asyncio.create_task((await conn.cursor()).execute("SELECT 1"))
    await asyncio.sleep(0)
    await conn.close()
    with pytest.raises(apymssql.InterfaceError):
        await query
    assert not conn.connected


async def test_context_manager_of_a_closed_or_lost_connection(params):
    admin = apymssql.connect(**params, autocommit=True)
    try:
        with apymssql.connect(**params) as conn:
            conn.close()
        async with await apymssql.async_connect(**params) as conn:
            await conn.close()

        with pytest.raises(KeyError):
            with apymssql.connect(**params) as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT @@SPID")
                admin.cursor().execute(f"KILL {cursor.fetchone()[0]}")
                raise KeyError
        with pytest.raises(KeyError):
            async with await apymssql.async_connect(**params) as conn:
                cursor = await conn.cursor()
                await cursor.execute("SELECT @@SPID")
                admin.cursor().execute(f"KILL {(await cursor.fetchone())[0]}")
                raise KeyError
    finally:
        admin.close()


# Transactions

async def test_new_transaction_after_an_error_ended_the_old_one(run):
    async def fail():
        with pytest.raises(apymssql.OperationalError):
            await run("execute", "SELECT CAST('x' AS INT)")

    async def count():
        await run("execute", "SELECT @@TRANCOUNT")
        return (await run("fetchone"))[0]

    await fail()
    await run("rollback", target=run.conn)
    assert await count() == 1

    await fail()
    with pytest.raises(apymssql.OperationalError):  # The work is lost
        await run("commit", target=run.conn)
    assert await count() == 1

    await fail()
    await run("autocommit", True, target=run.conn)
    assert await count() == 0


# Queries

@pytest.mark.parametrize("data", [b"\x00\xff\x01A", b"", b"it's", bytearray(b"\x80\x00"), memoryview(b"\xff")])
async def test_binary_parameter(run, data):
    await run("execute", "SELECT CAST(%s AS VARBINARY(10))", (data,))
    assert await run("fetchone") == (bytes(data),)
    await run("execute", "SELECT CAST(%(data)s AS VARBINARY(10))", {"data": data})
    assert await run("fetchone") == (bytes(data),)


async def test_zero_character_does_not_cut_the_statement(run):
    with pytest.raises(apymssql.OperationalError, match="zero"):
        await run("execute", "SELECT 1 --\0\nWHERE 1 = 0")


async def test_result_larger_than_a_block(run):
    await run("execute", """
        SELECT TOP 6000 n, CASE n % 3 WHEN 0 THEN NULL WHEN 1 THEN '' ELSE REPLICATE('x', n % 500) END
        FROM (SELECT ROW_NUMBER() OVER (ORDER BY a.number) AS n
              FROM master..spt_values a CROSS JOIN master..spt_values b) AS t ORDER BY n;
        SELECT 'next'
    """)
    rows = await run("fetchmany", 4500)
    rows.append(await run("fetchone"))
    rows += await run("fetchall")
    assert rows == [(n, (None, "", "x" * (n % 500))[n % 3]) for n in range(1, 6001)]
    assert run.cursor.rownumber == run.cursor.rowcount == 6000
    assert await run("nextset") is True
    assert await run("fetchall") == [("next",)]


async def test_value_larger_than_a_block(run):
    await run("execute", """
        SELECT REPLICATE(CAST('x' AS VARCHAR(MAX)), n) FROM (VALUES (3000000), (0), (5)) AS t (n)
    """)
    assert [len(row[0]) for row in await run("fetchall")] == [3000000, 0, 5]


MANY_ROWS = """
    SELECT TOP 20000000 a.number, NEWID() AS id, b.number AS other
    FROM master..spt_values a CROSS JOIN master..spt_values b CROSS JOIN master..spt_values c
"""


def test_signal_stops_fetchall(params):
    def stop(*args):
        raise KeyboardInterrupt

    conn = apymssql.connect(**params)
    cursor = conn.cursor()
    cursor.execute(MANY_ROWS)
    previous = signal.signal(signal.SIGALRM, stop)
    signal.setitimer(signal.ITIMER_REAL, 0.2)
    start = time.monotonic()
    try:
        with pytest.raises(KeyboardInterrupt):
            cursor.fetchall()
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)
    assert time.monotonic() - start < 2
    cursor.execute("SELECT 1")
    assert cursor.fetchall() == [(1,)]
    conn.close()


def test_other_thread_closes_during_fetchall(params):
    conn = apymssql.connect(**params)
    cursor = conn.cursor()
    cursor.execute(MANY_ROWS)
    timer = threading.Timer(0.2, conn.close)
    timer.start()
    start = time.monotonic()
    with pytest.raises(apymssql.Error):
        cursor.fetchall()
    assert time.monotonic() - start < 2
    timer.join()


@pytest.mark.parametrize("action", ["close", "rollback", "execute", "fetchone"])
def test_connection_used_while_converting_a_row(params, monkeypatch, action):
    # As a signal handler or __del__() could do it
    conn = apymssql.connect(**params)
    cursor = conn.cursor()
    cursor.execute("SELECT NEWID(), REPLICATE('x', 100), n FROM (VALUES (1), (2)) AS t (n)")
    results = []

    class UUID(uuid.UUID):
        def __init__(self, **kwargs):
            monkeypatch.undo()
            if action in ("close", "rollback"):
                getattr(conn, action)()
            elif action == "execute":
                other = conn.cursor()
                other.execute("SELECT 1, 2 UNION ALL SELECT 3, 4")
                results.extend(other.fetchall())
            else:
                with pytest.raises(apymssql.OperationalError):
                    cursor.fetchone()
            super().__init__(**kwargs)

    monkeypatch.setattr(uuid, "UUID", UUID)
    if action == "fetchone":
        assert [row[1:] for row in cursor.fetchall()] == [("x" * 100, 1), ("x" * 100, 2)]
    else:
        with pytest.raises(apymssql.OperationalError):
            cursor.fetchall()
    assert results == ([(1, 2), (3, 4)] if action == "execute" else [])
    if action != "close":
        cursor.execute("SELECT 5")
        assert cursor.fetchall() == [(5,)]
    conn.close()


async def test_money(run):
    await run("execute", """
        SELECT CAST(1.5 AS MONEY), CAST(-922337203685477.5808 AS MONEY),
               CAST(922337203685477.5807 AS MONEY), CAST(-0.0001 AS SMALLMONEY),
               CAST(214748.3647 AS SMALLMONEY), CAST(NULL AS MONEY)
    """)
    row = await run("fetchone")
    assert row == (
        Decimal("1.5"), Decimal("-922337203685477.5808"), Decimal("922337203685477.5807"),
        Decimal("-0.0001"), Decimal("214748.3647"), None,
    )
    assert run.cursor.description[0][1] == apymssql.DECIMAL


async def test_execute_drops_unread_rows(run):
    await run("execute", "SELECT number FROM master..spt_values; SELECT 'second'")
    await run("fetchone")
    await run("execute", "SELECT 2")
    assert await run("fetchall") == [(2,)]


async def test_rows_of_a_newer_statement_are_not_mixed_up(run):
    await run("execute", "SELECT 1 UNION ALL SELECT 2")
    other = await run("cursor", target=run.conn)
    await run("execute", "SELECT 'other'", target=other)
    with pytest.raises(apymssql.OperationalError):
        await run("fetchone")
    with pytest.raises(apymssql.OperationalError):
        await run("nextset")
    assert await run("fetchall", target=other) == [("other",)]


async def test_fetch_after_the_last_row_and_commit(run):
    await run("execute", "SELECT 1")
    assert await run("fetchall") == [(1,)]
    await run("commit", target=run.conn)
    assert await run("fetchall") == []


async def test_first_statement_without_rows(run):
    await run("execute", "SET NOCOUNT ON; DECLARE @a INT; SET @a = 1; SELECT @a AS a")
    assert run.cursor.description[0][0] == "a"
    assert await run("fetchall") == [(1,)]
    await run("execute", "SELECT 2")
    assert await run("fetchall") == [(2,)]


async def test_error_after_the_first_statement(run):
    with pytest.raises(apymssql.OperationalError, match="late"):
        await run("execute", "DECLARE @a INT; SET @a = 1; RAISERROR('late', 16, 1)")
    await run("execute", "SELECT 1")
    assert await run("fetchall") == [(1,)]


async def test_nextset(run):
    await run("execute", """
        SELECT 1 AS a UNION ALL SELECT 2; SELECT 1 AS b WHERE 1 = 0;
        DECLARE @x INT; SET @x = 3; SELECT @x AS c, 4 AS d
    """)
    assert await run("fetchone") == (1,)  # Leaves a row unread

    assert await run("nextset") is True
    assert [column[0] for column in run.cursor.description] == ["b"]
    assert await run("fetchall") == []

    assert await run("nextset") is True
    assert [column[0] for column in run.cursor.description] == ["c", "d"]
    assert await run("fetchall") == [(3, 4)]

    assert await run("nextset") is None
    assert await run("fetchall") == []


async def test_executemany_rowcount(run):
    await run("execute", "CREATE TABLE #t (a INT)")
    await run("executemany", "INSERT INTO #t VALUES (%s)", [(1,), (2,), (3,)])
    assert run.cursor.rowcount == 3
    await run("executemany", "INSERT INTO #t VALUES (%s)", [])
    assert run.cursor.rowcount == 0


async def test_description_without_a_result_set(run):
    await run("execute", "SELECT 1 AS a")
    assert run.cursor.description[0][0] == "a"
    await run("execute", "DECLARE @t TABLE (a int); INSERT INTO @t VALUES (1)")
    assert run.cursor.description is None
    await run("execute", "SELECT 1 AS a WHERE 1 = 0")
    assert run.cursor.description[0][0] == "a"


async def test_description_of_dates(run):
    now = "SYSDATETIME()"
    await run("execute", f"""
        SELECT CAST({now} AS DATE), CAST({now} AS TIME), {now}, SYSDATETIMEOFFSET(),
               GETDATE(), CAST({now} AS SMALLDATETIME)
    """)
    codes = [column[1] for column in run.cursor.description]
    assert codes == [apymssql.DATETIME] * 6
    assert isinstance((await run("fetchone"))[0], datetime.date)


async def test_cancelled_fetch_does_not_skip_rows(params):
    async with await apymssql.async_connect(**params) as conn:
        cursor = await conn.cursor()
        await cursor.execute(
            "SELECT a.number FROM master..spt_values a, master..spt_values b")
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(cursor.fetchmany(100000), 0.005)
        with pytest.raises(apymssql.OperationalError, match="cancelled"):
            await cursor.fetchone()
        await cursor.execute("SELECT 1")
        assert await cursor.fetchall() == [(1,)]


# Reading ahead

@pytest.fixture
def threads(monkeypatch):
    """Count the calls that go to a worker thread."""
    calls = []
    run_in_thread = AsyncConnection._run

    async def count(conn, tds, function, *args):
        calls.append(function)
        return await run_in_thread(conn, tds, function, *args)

    monkeypatch.setattr(AsyncConnection, "_run", count)
    return calls


NUMBERS = "SELECT n FROM (VALUES (1), (2), (3), (4)) AS t (n)"


@pytest.mark.parametrize("count, calls", [(0, 5), (3, 2), (4, 1), (5, 0)])
async def test_rows_read_ahead_need_no_thread(params, threads, count, calls):
    async with await apymssql.async_connect(**params, read_ahead_count=count) as conn:
        cursor = await conn.cursor()
        await cursor.execute(NUMBERS)
        assert [row async for row in cursor] == [(1,), (2,), (3,), (4,)]
        assert len(threads) == calls


async def test_pool_reads_ahead(params, threads):
    async with apymssql.create_pool(**params, read_ahead_count=2) as pool:
        async with pool.acquire() as conn, conn.cursor() as cursor:
            await cursor.execute(NUMBERS)
            assert await cursor.fetchmany(2) == [(1,), (2,)]
            assert not threads


async def test_negative_read_ahead_count(params):
    with pytest.raises(ValueError, match="read_ahead_count"):
        await apymssql.async_connect(**params, read_ahead_count=-1)


async def test_error_comes_after_the_rows_before_it(run):
    sql = "SELECT 6 / n FROM (VALUES (3), (2), (0), (1)) AS t (n); SELECT 'next'"
    await run("execute", sql)
    assert await run("fetchone") == (2,)
    assert await run("fetchmany", 1) == [(3,)]
    with pytest.raises(apymssql.OperationalError, match="zero"):
        await run("fetchone")
    assert await run("fetchone") is None

    await run("execute", sql)
    with pytest.raises(apymssql.OperationalError, match="zero"):
        await run("nextset")

    await run("execute", "SELECT 1")
    assert await run("fetchall") == [(1,)]


async def test_rows_read_ahead_are_dropped(params):
    async with await apymssql.async_connect(**params) as conn:
        cursor = await conn.cursor()
        await cursor.execute(NUMBERS)
        assert await cursor.fetchone() == (1,)
        await conn.commit()
        with pytest.raises(apymssql.OperationalError, match="newer statement"):
            await cursor.fetchone()

        await cursor.execute(NUMBERS)
        await conn.close()
        with pytest.raises(apymssql.InterfaceError):
            await cursor.fetchone()


async def test_rows_read_ahead_and_a_lost_connection(params):
    admin = apymssql.connect(**params, autocommit=True)
    try:
        conn = await apymssql.async_connect(**params)
        cursor = await conn.cursor()
        other = await conn.cursor()
        await cursor.execute("SELECT @@SPID FROM (VALUES (1), (2)) AS t (n)")
        admin.cursor().execute(f"KILL {(await cursor.fetchone())[0]}")
        with pytest.raises(apymssql.OperationalError):
            await other.execute("SELECT 1")
        with pytest.raises(apymssql.InterfaceError, match="closed"):
            await cursor.fetchone()
        await conn.close()
    finally:
        admin.close()


@pytest.mark.parametrize("fetch", [None, "fetchall", "nextset"])
async def test_error_does_not_keep_the_connection(params, fetch):
    conn = await apymssql.async_connect(**params)
    cursor = await conn.cursor()
    await cursor.execute("SELECT 6 / n FROM (VALUES (1), (0)) AS t (n)")
    if fetch:
        try:
            await getattr(cursor, fetch)()
        except apymssql.OperationalError:
            pass
    alive = weakref.ref(conn)
    gc.disable()  # Reference counting alone must free it, and so close it
    try:
        del conn, cursor
        assert alive() is None
    finally:
        gc.enable()


async def test_cancelled_call_does_not_run_later(params):
    async with await apymssql.async_connect(**params) as conn:
        cursor = await conn.cursor()
        tds = conn._tds_conn
        request = tds.request
        with tds.lock:  # The call waits for it in its thread
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(cursor.execute("SELECT 1"), 0.1)
        await asyncio.sleep(0.1)
        assert tds.request == request


# Short answers without a thread

LONG_ANSWER = "SELECT TOP 3000 a.number, a.name FROM master..spt_values a, master..spt_values b"


async def test_short_answer_needs_no_thread(params, threads):
    async with await apymssql.async_connect(**params) as conn:
        cursor = await conn.cursor()
        await cursor.execute("SELECT %s, N'é日'; SELECT 2", (1,))
        assert await cursor.fetchall() == [(1, "é日")]
        assert not threads
        with pytest.raises(apymssql.OperationalError, match="zero"):
            await cursor.execute("SELECT 1 / 0")
            await cursor.fetchall()


@pytest.mark.parametrize("options, sql", [
    ({"timeout": 20}, "SELECT 1"),
    ({"encryption": "require"}, "SELECT 1"),
    ({}, "SELECT 1 -- " + "x" * 5000),
    ({}, "SELECT 1, REPLICATE(CAST('x' AS varchar(max)), 100000)"),
])
async def test_other_statements_use_a_thread(params, threads, options, sql):
    async with await apymssql.async_connect(**params, **options) as conn:
        cursor = await conn.cursor()
        await cursor.execute(sql)
        assert (await cursor.fetchall())[0][0] == 1
        assert threads


async def test_event_loop_without_add_reader(params, threads, monkeypatch):
    def add_reader(*args):
        raise NotImplementedError

    monkeypatch.setattr(asyncio.get_running_loop(), "add_reader", add_reader)
    async with await apymssql.async_connect(**params) as conn:
        cursor = await conn.cursor()
        for number in range(3):
            await cursor.execute("SELECT %s", (number,))
            assert await cursor.fetchall() == [(number,)]
        assert len(threads) >= 3


async def test_timeout_of_an_async_query(params):
    conn = await apymssql.async_connect(**params, timeout=1)
    cursor = await conn.cursor()
    start = time.perf_counter()
    with pytest.raises(apymssql.OperationalError):
        await cursor.execute("WAITFOR DELAY '00:00:05'")
    assert time.perf_counter() - start < 4
    await conn.close()


async def test_waiting_for_an_answer_does_not_stop_the_event_loop(params):
    async with await apymssql.async_connect(**params) as conn:
        cursor = await conn.cursor()
        query = asyncio.create_task(cursor.execute("WAITFOR DELAY '00:00:00.500'; SELECT 1"))
        turns = 0
        while not query.done():
            await asyncio.sleep(0.01)
            turns += 1
        assert turns > 20
        assert await cursor.fetchall() == [(1,)]


async def test_statement_after_a_cancelled_one_stops_it(params):
    async with await apymssql.async_connect(**params) as conn:
        cursor = await conn.cursor()
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(cursor.execute("WAITFOR DELAY '00:00:03'; SELECT 1"), 0.1)
        start = time.perf_counter()
        await cursor.execute("SELECT 2")
        assert await cursor.fetchall() == [(2,)]
        assert time.perf_counter() - start < 1


async def test_tasks_share_a_connection(params):
    async with await apymssql.async_connect(**params) as conn:
        async def query(number):
            async with conn.cursor() as cursor:
                await cursor.execute("WAITFOR DELAY '00:00:00.010'; SELECT %s", (number,))
                try:
                    return await cursor.fetchone() == (number,)
                except apymssql.OperationalError as e:
                    return "newer statement" in str(e)

        assert all(await asyncio.gather(*map(query, range(50))))


async def test_commit_does_not_cancel_the_query_of_another_task(params):
    async with await apymssql.async_connect(**params) as conn:
        cursor = await conn.cursor()
        for _ in range(100):
            await asyncio.gather(conn.commit(), cursor.execute(LONG_ANSWER))
            await asyncio.gather(cursor.execute(LONG_ANSWER), conn.commit())


async def test_first_queries_of_a_shared_connection(params):
    for _ in range(5):
        conn = AsyncConnection(**params)  # The first query connects
        cursors = [await conn.cursor() for _ in range(5)]
        await asyncio.gather(*(cursor.execute(LONG_ANSWER) for cursor in cursors))
        await conn.close()


async def test_close_waits_for_the_query_of_another_task(params):
    for _ in range(5):
        conn = await apymssql.async_connect(**params)
        cursor = await conn.cursor()
        query = asyncio.create_task(
            cursor.execute("WAITFOR DELAY '00:00:00.100'; " + LONG_ANSWER))
        await asyncio.sleep(0.02)
        assert conn._busy()
        await conn.close()
        await query
        assert not conn._busy()


# Connecting, rows and values

@pytest.mark.parametrize("autocommit, count", [(False, 1), (True, 0)])
async def test_transaction_of_a_new_connection(params, autocommit, count):
    sql = "SELECT @@TRANCOUNT"
    assert value(params, sql, autocommit=autocommit) == count
    async with await apymssql.async_connect(**params, autocommit=autocommit) as conn:
        cursor = await conn.cursor()
        await cursor.execute(sql)
        assert await cursor.fetchone() == (count,)


async def test_decimals(run):
    numbers = []
    for precision in range(1, 39):
        for scale in {0, 1, precision // 2, precision - 1, precision}:
            digits = ("1234567890" * 4)[:precision]
            number = f"{digits[:precision - scale]}.{digits[precision - scale:]}"
            for text in (number, "-" + number, "0", "9" * (precision - scale) or "0"):
                numbers.append((text, precision, scale))
    for start in range(0, len(numbers), 100):
        part = numbers[start:start + 100]
        await run("execute", "SELECT " + ", ".join(
            f"CAST('{text}' AS decimal({p}, {s}))" for text, p, s in part))
        row = await run("fetchone")
        # The number of digits after the point has to be right too
        assert [format(number, "f") for number in row] == [
            format(Decimal(text).quantize(Decimal(1).scaleb(-s), context=Context(prec=60)), "f")
            for text, p, s in part]


async def test_garbage_collector_and_rows(run):
    await run("execute", "SELECT 1, N'a', CAST(1 AS decimal(9, 2)), GETDATE(), NULL")
    assert not gc.is_tracked(await run("fetchone"))
    await run("execute", "SELECT NEWID()")
    assert gc.is_tracked(await run("fetchone"))


def test_fetchone_state(params):
    conn = apymssql.connect(**params)
    cursor = conn.cursor()
    cursor.execute(NUMBERS)
    for number in range(1, 5):
        assert cursor.fetchone() == (number,)
        assert cursor.rownumber == number
    assert cursor.fetchone() is None
    assert cursor.fetchone() is None
    assert (cursor.rownumber, cursor.rowcount) == (4, 4)
    conn.close()
    with pytest.raises(apymssql.InterfaceError):
        cursor.fetchone()


MOMENT = datetime.datetime(2024, 5, 6, 7, 8, 9, 123456)
UTC = datetime.timezone.utc


@pytest.mark.parametrize("sql_type", ["datetime", "smalldatetime", "datetime2", "datetimeoffset"])
@pytest.mark.parametrize("moment", [MOMENT, MOMENT.replace(tzinfo=UTC)])
async def test_datetime_parameter(run, sql_type, moment):
    await run("execute", f"CREATE TABLE #t (a {sql_type})")
    for sql, args in [
        ("INSERT INTO #t VALUES (%s)", (moment,)),
        ("INSERT INTO #t VALUES (%(a)s)", {"a": moment}),
        ("INSERT INTO #t VALUES (%s) -- %%", [moment]),
        ("INSERT INTO #t VALUES (%s)", moment),
    ]:
        await run("execute", sql, args)
    await run("execute", "SELECT a FROM #t")
    expected = MOMENT.replace(microsecond=123000)
    if sql_type == "smalldatetime":
        expected = MOMENT.replace(second=0, microsecond=0)
    elif sql_type == "datetimeoffset":
        expected = expected.replace(tzinfo=UTC)
    assert await run("fetchall") == [(expected,)] * 4


async def test_datetime_parameter_of_a_procedure(run):
    await run("execute", "CREATE PROCEDURE #p @a datetime, @b datetime2 AS SELECT @a, @b")
    await run("callproc", "#p", (MOMENT, apymssql.datetime2(2024, 5, 6, 7, 8, 9, 123456)))
    assert await run("fetchall") == [(MOMENT.replace(microsecond=123000), MOMENT)]


async def test_text_parameter_of_a_procedure(run):
    await run("execute", "CREATE PROCEDURE #p @a nvarchar(20), @b varchar(20) AS SELECT @a, @b")
    await run("callproc", "#p", ("é日'本", "it's"))
    assert await run("fetchall") == [("é日'本", "it's")]


async def test_datetime_ignores_the_date_format_of_the_language(run):
    await run("execute", "SET LANGUAGE French")
    await run("execute", "SELECT CAST(%s AS datetime)", (MOMENT,))
    assert await run("fetchone") == (MOMENT.replace(microsecond=123000),)


async def test_use_datetime2(params):
    sql = "SELECT CAST(%s AS datetime2)"
    conn = apymssql.connect(**params, use_datetime2=True)
    cursor = conn.cursor()
    for args in ((MOMENT,), {"a": MOMENT}, MOMENT):
        cursor.execute(sql.replace("%s", "%(a)s") if type(args) is dict else sql, args)
        assert cursor.fetchone() == (MOMENT,)
    cursor.execute("SELECT 1 WHERE CAST('2024-05-06T07:08:09.123456' AS datetime2) IN %s",
                   ((MOMENT, None),))
    assert cursor.fetchone() == (1,)
    cursor.execute("CREATE PROCEDURE #p @a datetime2 AS SELECT @a")
    cursor.callproc("#p", (MOMENT,))
    assert cursor.fetchone() == (MOMENT,)
    conn.close()

    async with await apymssql.async_connect(**params, use_datetime2=True) as conn:
        cursor = await conn.cursor()
        await cursor.execute(sql, (MOMENT,))
        assert await cursor.fetchone() == (MOMENT,)
    async with apymssql.create_pool(**params, use_datetime2=True) as pool:
        assert await pool.fetchval(sql, (MOMENT,)) == MOMENT


def test_bulk_copy_datetimes(params):
    conn = apymssql.connect(**params)
    try:
        cursor = conn.cursor()
        cursor.execute("CREATE TABLE #t (a datetime, b datetime2, c datetimeoffset)")
        conn.bulk_copy("#t", [(MOMENT,) * 3, (MOMENT.replace(tzinfo=UTC),) * 3])
        cursor.execute("SELECT * FROM #t")
        assert cursor.fetchall() == [
            (MOMENT.replace(microsecond=123000), MOMENT, MOMENT.replace(tzinfo=UTC))] * 2
    finally:
        conn.close()


@pytest.mark.parametrize("sql_type, value, expected", [
    ("varbinary(20)", b"\0\xff", b"\0\xff"),
    ("varbinary(20)", bytearray(b"\0\xff"), b"\0\xff"),
    ("varbinary(20)", memoryview(b"\0\xff"), b"\0\xff"),
    ("decimal(9, 2)", Decimal("1E+3"), Decimal("1000.00")),
    ("decimal(38, 10)", Decimal("-1234567890123456789012345678.0123456789"), None),
    ("float", 0.1, None),
    ("bit", True, None),
    ("time", datetime.time(1, 2, 3, 456789), None),
    ("date", datetime.date(2024, 5, 6), None),
    ("datetimeoffset", MOMENT.replace(
        tzinfo=datetime.timezone(datetime.timedelta(hours=2))), None),
])
def test_bulk_copy_values(params, sql_type, value, expected):
    conn = apymssql.connect(**params)
    try:
        cursor = conn.cursor()
        cursor.execute(f"CREATE TABLE #t (a {sql_type})")
        conn.bulk_copy("#t", [(value,), (None,)])
        cursor.execute("SELECT a FROM #t")
        assert cursor.fetchall() == [(value if expected is None else expected,), (None,)]
    finally:
        conn.close()


async def test_rollback_after_a_cancelled_batch(params):
    async with await apymssql.async_connect(**params) as conn:
        cursor = await conn.cursor()
        await cursor.execute("CREATE TABLE #t (a int)")
        await conn.commit()
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(cursor.execute(
                "INSERT INTO #t VALUES (1); WAITFOR DELAY '00:00:03'; INSERT INTO #t VALUES (2)",
            ), 0.2)
        await conn.rollback()
        await cursor.execute("SELECT a FROM #t")
        assert await cursor.fetchall() == []


def test_bulk_copy_text(params):
    conn = apymssql.connect(**params)
    try:
        cursor = conn.cursor()
        cursor.execute("CREATE TABLE #t (a nvarchar(20), b varchar(20), c uniqueidentifier)")
        guid = uuid.uuid4()
        rows = [("é日'本", "it's", guid), ("\U0001f600", None, None)]
        conn.bulk_copy("#t", rows)
        cursor.execute("SELECT * FROM #t ORDER BY b DESC")
        assert cursor.fetchall() == rows
    finally:
        conn.close()


# Pool

@pytest.fixture
async def table(params):
    """Name of an empty table that exists during the test."""
    conn = apymssql.connect(**params, autocommit=True)
    cursor = conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS apymssql_regressions")
    cursor.execute("CREATE TABLE apymssql_regressions (a INT)")
    yield "apymssql_regressions"
    cursor.execute("DROP TABLE apymssql_regressions")
    conn.close()


async def test_pool_commits(params, table):
    async with apymssql.create_pool(**params) as pool:
        await pool.execute(f"INSERT INTO {table} VALUES (1)")
        # Statements after the first result belong to the call too
        await pool.execute(f"SELECT 1; INSERT INTO {table} VALUES (2)")
        await pool.fetchone(
            f"SELECT number FROM master..spt_values; INSERT INTO {table} VALUES (3)")
        assert await pool.fetchval(f"INSERT INTO {table} OUTPUT inserted.a VALUES (4)") == 4
        with pytest.raises(apymssql.OperationalError):
            await pool.execute(f"INSERT INTO {table} VALUES (5); SELECT 1 / 0")
    rows = value(params, f"SELECT STRING_AGG(a, ',') WITHIN GROUP (ORDER BY a) FROM {table}")
    assert rows == "1,2,3,4"


async def test_released_connection_has_no_state(params, table):
    state = """
        SELECT @@SPID, @@TRANCOUNT, @@LOCK_TIMEOUT, OBJECT_ID('tempdb..#t'), @@OPTIONS,
               @@TEXTSIZE, DB_NAME()
    """
    async with apymssql.create_pool(**params, max_size=1) as pool:
        before = await pool.fetchone(state)
        assert before[1] == 1
        async with pool.connection() as conn:
            cursor = await conn.cursor()
            await cursor.execute(f"""
                SET LOCK_TIMEOUT 5; SET ANSI_NULLS OFF; CREATE TABLE #t (a INT); USE master;
                INSERT INTO tempdb..{table} VALUES (1); BEGIN TRAN
            """)
            conn.as_dict = True
            await cursor.execute("SELECT number FROM master..spt_values")
            await cursor.fetchone()
        assert await pool.fetchone(state) == before
        assert await pool.fetchval(f"SELECT COUNT(*) FROM {table}") == 0

        async with pool.connection() as conn:
            await conn.autocommit(True)
        assert await pool.fetchone(state) == before


async def test_pool_replaces_dead_connections(params):
    admin = apymssql.connect(**params, autocommit=True)
    try:
        async with apymssql.create_pool(**params, max_size=1) as pool:
            session = await pool.fetchval("SELECT @@SPID")
            admin.cursor().execute(f"KILL {session}")
            await asyncio.sleep(0.2)
            assert await pool.fetchval("SELECT 1") == 1  # Lost while idle

            async with pool.connection() as conn:
                cursor = await conn.cursor()
                await cursor.execute("SELECT @@SPID")
                (session,) = await cursor.fetchone()
                admin.cursor().execute(f"KILL {session}")
                await asyncio.sleep(0.2)
                with pytest.raises(apymssql.OperationalError):
                    await cursor.execute("SELECT 1")
                assert not conn.connected
            assert await pool.fetchval("SELECT 1") == 1  # Lost while in use
            assert pool.size == 1
    finally:
        admin.close()


async def test_acquire_after_release_of_a_closed_connection(params):
    async with apymssql.create_pool(**params, max_size=1) as pool:
        conn = await pool.acquire()
        waiting = asyncio.create_task(pool.acquire())
        await asyncio.sleep(0.05)
        await conn.close()
        await pool.release(conn)
        await pool.release(await asyncio.wait_for(waiting, 5))
        assert pool.size == 1


async def test_cancelled_query_does_not_block_or_shrink_the_pool(params):
    async with apymssql.create_pool(**params, max_size=1) as pool:
        start = time.perf_counter()
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(pool.execute("WAITFOR DELAY '00:00:02'"), 0.3)
        assert time.perf_counter() - start < 1
        assert await asyncio.wait_for(pool.fetchval("SELECT 1"), 10) == 1


async def test_cancelled_autocommit_does_not_reach_the_next_user(params):
    # With a timeout a thread waits for the query, and autocommit() has to wait for that
    async with apymssql.create_pool(**params, max_size=1, timeout=20) as pool:
        async with pool.acquire() as conn:
            cursor = await conn.cursor()
            for call in (cursor.execute("WAITFOR DELAY '00:00:00.500'"), conn.autocommit(True)):
                with pytest.raises(asyncio.TimeoutError):
                    await asyncio.wait_for(call, 0.1)
        async with pool.acquire() as conn:
            assert conn.autocommit_state is False
            cursor = await conn.cursor()
            await cursor.execute("SELECT @@TRANCOUNT")
            assert await cursor.fetchone() == (1,)


async def test_failed_connect_does_not_use_up_the_pool(params):
    pool = apymssql.create_pool(**{**params, "password": "wrong"}, max_size=1)
    for _ in range(2):
        with pytest.raises(apymssql.OperationalError):
            await asyncio.wait_for(pool.acquire(), 10)
    assert pool.size == 0


async def test_documented_context_managers(params):
    async with apymssql.create_pool(**params, max_size=1) as pool:
        for _ in range(2):
            async with pool.acquire() as conn:
                async with conn.cursor() as cursor:
                    await cursor.execute("SELECT 1")
                    assert await cursor.fetchone() == (1,)
        assert pool.available == 1
