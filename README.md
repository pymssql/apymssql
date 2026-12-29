# apymssql

**Async and sync DB-API driver for Microsoft SQL Server using FreeTDS**

apymssql is a Python database driver for Microsoft SQL Server that provides both
synchronous (DB-API 2.0) and asynchronous interfaces. It's built on top of FreeTDS
and written in Cython for high performance.

## Features

- ✅ **Dual API**: Both sync and async interfaces
- ✅ **DB-API 2.0 compliant** (PEP-249)
- ✅ **Async/await support** with asyncio
- ✅ **Connection pooling** for async connections
- ✅ **FreeTDS based** - no external dependencies when using wheels
- ✅ **Cython implementation** for performance
- ✅ **Type hints** included
- ✅ **Python 3.9+** support

## Installation

```bash
pip install apymssql
```

**Note**: You need FreeTDS installed on your system. On Ubuntu/Debian:

```bash
sudo apt-get install freetds-dev
```

On macOS with Homebrew:

```bash
brew install freetds
```

## Quick Start

### Synchronous Usage (DB-API 2.0)

```python
import apymssql

# Connect to SQL Server
conn = apymssql.connect(
    server="localhost",
    port=1433,
    user="sa",
    password="your_password",
    database="your_database"
)

# Create cursor and execute query
cursor = conn.cursor()
cursor.execute("SELECT @@VERSION")

# Fetch results
for row in cursor:
    print(row)

# Close connection
conn.close()
```

### Context Manager (Sync)

```python
import apymssql

with apymssql.connect("localhost", "sa", "password", "mydb") as conn:
    with conn.cursor() as cursor:
        cursor.execute("SELECT * FROM users")
        for row in cursor:
            print(row)
```

### Asynchronous Usage

```python
import asyncio
import apymssql

async def main():
    # Connect to SQL Server
    conn = await apymssql.async_connect(
        server="localhost",
        user="sa",
        password="your_password",
        database="your_database"
    )
    
    try:
        # Create cursor and execute query
        cursor = await conn.cursor()
        await cursor.execute("SELECT @@VERSION")
        
        # Fetch results
        async for row in cursor:
            print(row)
        
    finally:
        await conn.close()

asyncio.run(main())
```

### Async Context Manager

```python
import asyncio
import apymssql

async def main():
    async with await apymssql.async_connect("localhost", "sa", "password") as conn:
        async with conn.cursor() as cursor:
            await cursor.execute("SELECT 1 AS value")
            row = await cursor.fetchone()
            print(row)  # {'value': 1} or (1,)

asyncio.run(main())
```

### Connection Pool

```python
import asyncio
import apymssql

async def main():
    # Create connection pool
    pool = apymssql.create_pool(
        server="localhost",
        user="sa",
        password="password",
        database="mydb",
        min_size=2,
        max_size=10
    )
    
    async with pool:
        # Execute query using pool
        rows = await pool.fetchall("SELECT * FROM users")
        print(rows)
        
        # Or acquire connection explicitly
        async with pool.acquire() as conn:
            async with conn.cursor() as cursor:
                await cursor.execute("SELECT 1")
                print(await cursor.fetchone())

asyncio.run(main())
```

- `pool.execute()`, `fetchone()`, `fetchall()` and `fetchval()` commit when they succeed.
- With a connection from `pool.acquire()`, call `await conn.commit()` yourself. Releasing
  the connection rolls back changes that were not committed.
- The next user gets a released connection in the state of a new one. Temporary tables
  and `SET` options are gone.

### Parameterized Queries

```python
import apymssql

conn = apymssql.connect("localhost", "sa", "password", "mydb")
cursor = conn.cursor()

# Using %s placeholders
cursor.execute("SELECT * FROM users WHERE id = %s", (42,))
user = cursor.fetchone()

# Using named placeholders
cursor.execute(
    "SELECT * FROM users WHERE name = %(name)s AND age > %(age)s",
    {"name": "John", "age": 25}
)
users = cursor.fetchall()

conn.close()
```

`bytes` and `bytearray` are sent as binary values. For text columns, pass `str`.

#### Dates with Microseconds

A `datetime` is sent with milliseconds, as in pymssql, because `DATETIME` does not accept
more decimals. **Microseconds are cut off, also for `DATETIME2` columns.** To send them,
open the connection with `use_datetime2`, or wrap a value in `datetime2`:

```python
conn = apymssql.connect("localhost", "sa", "password", "mydb", use_datetime2=True)

value = apymssql.datetime2(2024, 1, 2, 3, 4, 5, 123456)
cursor.execute("INSERT INTO events (created) VALUES (%s)", (value,))
```

`DATETIME` and `SMALLDATETIME` columns then refuse values with microseconds. Write
`CAST(%s AS datetime2)` for them.

- A `datetime` with a UTC offset of zero is sent without the offset. With another offset
  it is sent with microseconds and offset, which `DATETIME` does not accept.
- `Connection.bulk_copy()` always keeps microseconds, and works with both column types.

### Several Statements on One Connection

Executing a statement, or `commit()` and `rollback()`, drops the unread rows of the
previous statement, also those of another cursor. Fetching them then raises
`OperationalError`.

### Reading Ahead

`execute()` and `nextset()` of an async cursor also read the first rows, by default up to
101. Fetching these rows needs no thread, which makes small results faster. Set another
number with `read_ahead_count`, for `async_connect()` or `create_pool()`:

```python
import apymssql

pool = apymssql.create_pool("localhost", "sa", "password", read_ahead_count=500)
```

- **More rows** help if you read larger results row by row. To get a whole result without
  another thread call, the number must be larger than the number of rows.
- **Fewer rows, or 0 to turn it off,** help if the values are very large, if the server
  produces rows slowly, or if you often read only the first row of a large result.
  `execute()` waits for all rows that it reads ahead, and keeps them in memory.
- **Errors** in rows that were read ahead are raised when you fetch them. But if the
  connection is lost or `timeout` ends the query while reading ahead, the transaction is
  lost too, even if you never fetch those rows.

### Many Async Connections

The event loop itself sends short statements (up to 4,000 bytes) and reads short answers.
Other async calls that use the server need a thread of asyncio's default executor, which
has CPU count + 4 threads, at most 32. These are long statements and answers, `commit()`
and `rollback()`, all statements of a connection with `timeout` or encryption, and all
statements in the default event loop of Windows.

If queries that wait for a lock use all threads, the `commit()` that would release the
lock cannot run. With more connections than that, set a larger executor with
`loop.set_default_executor()`, or `SET LOCK_TIMEOUT`.

A `timeout` in `freetds.conf` has no effect on statements that the event loop sends. Use
the `timeout` parameter instead.

### Cancelling Async Queries

After a query was cancelled, for example by `asyncio.wait_for()`, the next statement on
the connection stops it on the server. `commit()` and `rollback()` do that too. If a
thread was already waiting for the answer, they wait until the cancelled query ends.

A cancelled `INSERT` may or may not have been carried out, and of several statements in
one `execute()`, perhaps only the first ones. **Call `rollback()` after cancelling:**
`commit()` would store such a half-finished change. With autocommit, it is stored already.

### Transactions

```python
import apymssql

conn = apymssql.connect("localhost", "sa", "password", "mydb")
conn.autocommit(False)  # Enable transactions

cursor = conn.cursor()

try:
    cursor.execute("INSERT INTO users (name) VALUES ('Alice')")
    cursor.execute("INSERT INTO users (name) VALUES ('Bob')")
    conn.commit()
except Exception as e:
    conn.rollback()
    print(f"Error: {e}")
finally:
    conn.close()
```

## API Reference

### Synchronous API

#### `connect(server, user, password, database, ...)`

Create a new synchronous connection.

**Parameters:**
- `server` (str): Server hostname or IP (default: "localhost")
- `port` (int): TCP port (default: 1433)
- `user` (str | None): Username
- `password` (str | None): Password
- `database` (str): Database name
- `charset` (str): Character set (default: "UTF-8")
- `timeout` (int): Query timeout in seconds (default: 0, no timeout)
- `login_timeout` (int): Login timeout (default: 60). FreeTDS has only one for the whole
  process, so connections opened at the same time should use the same value.
- `autocommit` (bool): Enable autocommit (default: False)
- `as_dict` (bool): Return rows as dicts (default: False)
- `tds_version` (str): TDS version ("7.0" to "7.4")
- `encryption` (str): Encryption level ("off", "request", "require"). "require" fails
  if the server cannot encrypt. It checks the certificate only if `freetds.conf` sets a
  `ca file`.
- `read_only` (bool): Read-only intent (default: False)
- `use_datetime2` (bool): Send microseconds of `datetime` values (default: False). See
  [Dates with Microseconds](#dates-with-microseconds).

#### `Connection` Methods

- `cursor()`: Create a new cursor
- `commit()`: Commit transaction
- `rollback()`: Rollback transaction
- `close()`: Close connection
- `autocommit(status)`: Enable/disable autocommit

#### `Cursor` Methods

- `execute(sql, params)`: Execute SQL statement
- `executemany(sql, params_seq)`: Execute multiple times
- `fetchone()`: Fetch one row
- `fetchmany(size)`: Fetch multiple rows
- `fetchall()`: Fetch all rows
- `close()`: Close cursor

### Asynchronous API

#### `async_connect(server, user, password, ...)`

Create a new asynchronous connection. It takes the parameters of `connect()`, and:

- `read_ahead_count` (int): Rows that `execute()` reads ahead (default: 101). See
  [Reading Ahead](#reading-ahead).

#### `AsyncConnection` Methods

- `cursor()`: Create async cursor (awaitable, or with `async with`)
- `commit()`: Commit transaction (awaitable)
- `rollback()`: Rollback transaction (awaitable)
- `close()`: Close connection (awaitable)

#### `AsyncCursor` Methods

- `execute(sql, params)`: Execute SQL (awaitable)
- `fetchone()`: Fetch one row (awaitable)
- `fetchmany(size)`: Fetch multiple rows (awaitable)
- `fetchall()`: Fetch all rows (awaitable)

#### `create_pool(server, user, password, ...)`

Create a connection pool. It takes the parameters of `async_connect()`.

**Additional Parameters:**
- `min_size` (int): Minimum connections (default: 1)
- `max_size` (int): Maximum connections (default: 10)

#### `ConnectionPool` Methods

- `acquire()`: Acquire connection (awaitable, or with `async with`)
- `release(conn)`: Release connection (awaitable)
- `connection()`: Context manager for acquiring/releasing
- `execute(sql, params)`: Execute, fetch all and commit (awaitable)
- `fetchone(sql, params)`: Execute, fetch one and commit (awaitable)
- `fetchall(sql, params)`: Execute, fetch all and commit (awaitable)
- `fetchval(sql, params, column)`: Execute, get single value and commit (awaitable)
- `close()`: Close all connections (awaitable)

## Exceptions

apymssql follows DB-API 2.0 exception hierarchy:

- `Warning`
- `Error`
  - `InterfaceError`
  - `DatabaseError`
    - `DataError`
    - `OperationalError`
    - `IntegrityError`
    - `InternalError`
    - `ProgrammingError`
    - `NotSupportedError`

## Type Objects

DB-API type objects for column type checking:

- `STRING`: Character data
- `BINARY`: Binary data
- `NUMBER`: Numeric data
- `DATETIME`: Date/time data
- `DECIMAL`: Decimal/numeric data

## Building from Source

```bash
git clone https://github.com/apymssql/apymssql.git
cd apymssql
pip install -e ".[dev]"
```

## Requirements

- Python 3.9+
- FreeTDS 1.1+
- Cython 3.0+ (for building)

## License

LGPL-2.1-or-later

## Credits

Based on pymssql (https://github.com/pymssql/pymssql)
