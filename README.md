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
        async with await conn.cursor() as cursor:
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
        async with pool.connection() as conn:
            async with await conn.cursor() as cursor:
                await cursor.execute("SELECT 1")
                print(await cursor.fetchone())

asyncio.run(main())
```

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
- `timeout` (int): Query timeout in seconds
- `login_timeout` (int): Login timeout (default: 60)
- `autocommit` (bool): Enable autocommit (default: False)
- `as_dict` (bool): Return rows as dicts (default: False)
- `tds_version` (str): TDS version ("7.0" to "7.4")
- `encryption` (str): Encryption level ("off", "request", "require")
- `read_only` (bool): Read-only intent (default: False)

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

Create a new asynchronous connection.

#### `AsyncConnection` Methods

- `cursor()`: Create async cursor (awaitable)
- `commit()`: Commit transaction (awaitable)
- `rollback()`: Rollback transaction (awaitable)
- `close()`: Close connection (awaitable)

#### `AsyncCursor` Methods

- `execute(sql, params)`: Execute SQL (awaitable)
- `fetchone()`: Fetch one row (awaitable)
- `fetchmany(size)`: Fetch multiple rows (awaitable)
- `fetchall()`: Fetch all rows (awaitable)

#### `create_pool(server, user, password, ...)`

Create a connection pool.

**Additional Parameters:**
- `min_size` (int): Minimum connections (default: 1)
- `max_size` (int): Maximum connections (default: 10)

#### `ConnectionPool` Methods

- `acquire()`: Acquire connection (awaitable)
- `release(conn)`: Release connection (awaitable)
- `connection()`: Context manager for acquiring/releasing
- `execute(sql, params)`: Execute and fetch all (awaitable)
- `fetchone(sql, params)`: Execute and fetch one (awaitable)
- `fetchall(sql, params)`: Execute and fetch all (awaitable)
- `fetchval(sql, params, column)`: Execute and get single value (awaitable)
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
