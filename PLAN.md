# apymssql - Implementation Plan

## Project Overview

**apymssql** is a Python database driver for Microsoft SQL Server that provides both synchronous (DB-API 2.0) and asynchronous interfaces. Built on top of FreeTDS and written in Cython for high performance.

## Features

- ✅ **Dual API**: Both sync and async interfaces
- ✅ **DB-API 2.0 compliant** (PEP-249)
- ✅ **Async/await support** with asyncio
- ✅ **Connection pooling** for async connections
- ✅ **FreeTDS based** - no external dependencies when using wheels
- ✅ **Cython implementation** for performance
- ✅ **Type hints** included
- ✅ **Python 3.9+** support

---

## Architecture

```
apymssql/
├── src/apymssql/
│   ├── __init__.py          # Public API, exports
│   ├── _tds.pyx             # Cython wrapper for FreeTDS (low-level)
│   ├── _tds.pxd             # Cython declarations for FreeTDS
│   ├── _tds.pyi             # Type stubs for Cython module
│   ├── connection.py        # Sync Connection + DB-API connect()
│   ├── cursor.py            # Sync Cursor (DB-API 2.0)
│   ├── aconnection.py       # Async Connection
│   ├── acursor.py           # Async Cursor
│   ├── pool.py              # Async connection pool
│   ├── exceptions.py        # DB-API exception hierarchy
│   ├── types.py             # Type objects and constants
│   └── py.typed             # PEP 561 marker
├── tests/
│   ├── __init__.py
│   ├── conftest.py
│   ├── test_apymssql.py     # Unit tests
│   └── test_integration.py  # Integration tests (requires MSSQL)
├── pyproject.toml
├── setup.py
├── README.md
└── PLAN.md
```

---

## Component Details

### 1. Low-Level Layer (`_tds.pyx`)

Cython module that wraps FreeTDS/db-lib API:

- `TDSConnection` class - wraps `DBPROCESS`
- Error/message handlers
- Type conversion (SQL Server → Python)
- Query execution
- Result fetching

**Key functions:**
- `initialize()` - Initialize db-lib
- `shutdown()` - Cleanup db-lib
- `set_login_timeout()`, `set_query_timeout()`

### 2. Sync API (`connection.py`, `cursor.py`)

DB-API 2.0 compliant synchronous interface:

**Connection:**
- `connect()` - Main entry point
- `cursor()` - Create cursor
- `commit()` / `rollback()` - Transaction management
- `close()` - Close connection
- `autocommit()` - Toggle autocommit mode

**Cursor:**
- `execute()` / `executemany()` - Execute queries
- `fetchone()` / `fetchmany()` / `fetchall()` - Fetch results
- `callproc()` - Call stored procedures
- `description` - Column metadata
- `rowcount` - Affected rows

### 3. Async API (`aconnection.py`, `acursor.py`)

Asynchronous interface using asyncio:

**AsyncConnection:**
- `async_connect()` - Async connection factory
- `await cursor()` - Create async cursor
- `await commit()` / `rollback()` - Async transactions
- `await close()` - Async close

**AsyncCursor:**
- `await execute()` - Async query execution
- `await fetchone/all/many()` - Async fetch
- `async for row in cursor` - Async iteration

### 4. Connection Pool (`pool.py`)

Async connection pooling:

- `create_pool()` - Create pool
- `await acquire()` / `release()` - Get/release connections
- `await fetchone/all/val()` - Convenience methods
- Context manager support

### 5. Exceptions (`exceptions.py`)

DB-API 2.0 exception hierarchy:

```
Warning
Error
├── InterfaceError
└── DatabaseError
    ├── DataError
    ├── OperationalError
    │   ├── TimeoutError
    │   └── ConnectionError
    ├── IntegrityError
    ├── InternalError
    ├── ProgrammingError
    └── NotSupportedError
```

### 6. Types (`types.py`)

- DB-API type objects: `STRING`, `BINARY`, `NUMBER`, `DATETIME`, `DECIMAL`
- `DBType` enum - SQL Server data types
- `TDSVersion` enum - TDS protocol versions
- `EncryptionLevel` enum

---

## Test Results

### Summary

| Category | Tests | Status |
|----------|-------|--------|
| **Sync Connection** | 12 | ✅ Pass |
| **Async Connection** | 5 | ✅ Pass |
| **Connection Pool** | 5 | ✅ Pass |
| **Data Types** | 7 | ✅ Pass |
| **Unit Tests** | 33 | ✅ Pass |
| **Total** | **62** | ✅ **All Pass** |

### Test Coverage

**Sync API:**
- ✅ Connection/disconnection
- ✅ SELECT queries
- ✅ Parameterized queries (positional and named)
- ✅ fetchone/fetchmany/fetchall
- ✅ Context managers
- ✅ CREATE TABLE / INSERT
- ✅ Transactions (commit/rollback)
- ✅ Stored procedures
- ✅ Dict result format

**Async API:**
- ✅ Async connection
- ✅ Async queries
- ✅ Async iteration over rows
- ✅ Async context managers

**Connection Pool:**
- ✅ Pool creation/initialization
- ✅ acquire/release connections
- ✅ fetchone/fetchall/fetchval
- ✅ Concurrent access (10 concurrent queries)

**Data Types:**
- ✅ TINYINT, SMALLINT, INT, BIGINT
- ✅ FLOAT, REAL
- ✅ VARCHAR, NVARCHAR, TEXT
- ✅ DATE, DATETIME
- ✅ VARBINARY
- ✅ DECIMAL
- ✅ NULL handling

---

## Usage Examples

### Synchronous

```python
import apymssql

# Connect
conn = apymssql.connect(
    server="localhost",
    port=1433,
    user="sa",
    password="password",
    database="mydb"
)

# Execute query
cursor = conn.cursor()
cursor.execute("SELECT * FROM users WHERE id = %s", (42,))

# Fetch results
for row in cursor:
    print(row)

# Close
conn.close()
```

### Context Manager (Sync)

```python
import apymssql

with apymssql.connect("localhost", "sa", "password", "mydb") as conn:
    with conn.cursor() as cursor:
        cursor.execute("SELECT 1")
        print(cursor.fetchone())
```

### Asynchronous

```python
import asyncio
import apymssql

async def main():
    conn = await apymssql.async_connect(
        server="localhost",
        user="sa",
        password="password"
    )
    
    cursor = await conn.cursor()
    await cursor.execute("SELECT @@VERSION")
    
    async for row in cursor:
        print(row)
    
    await conn.close()

asyncio.run(main())
```

### Connection Pool

```python
import asyncio
import apymssql

async def main():
    async with apymssql.create_pool(
        server="localhost",
        user="sa",
        password="password",
        min_size=2,
        max_size=10
    ) as pool:
        # Convenience methods
        rows = await pool.fetchall("SELECT * FROM users")
        value = await pool.fetchval("SELECT COUNT(*) FROM users")
        
        # Or use connection directly
        async with pool.connection() as conn:
            cursor = await conn.cursor()
            await cursor.execute("SELECT 1")
            print(await cursor.fetchone())

asyncio.run(main())
```

---

## Build Requirements

- Python 3.9+
- FreeTDS 1.1+ (`libsybdb`, `libct`)
- Cython 3.0+

### Install FreeTDS

**Ubuntu/Debian:**
```bash
sudo apt-get install freetds-dev
```

**macOS (Homebrew):**
```bash
brew install freetds
```

### Build

```bash
cd apymssql
pip install -e ".[dev]"
```

---

## Configuration Options

### Connection Parameters

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `server` | str | "localhost" | Server hostname |
| `port` | int | 1433 | TCP port |
| `user` | str | None | Username |
| `password` | str | None | Password |
| `database` | str | "" | Database name |
| `charset` | str | "UTF-8" | Character set |
| `timeout` | int | 0 | Query timeout (0 = no timeout) |
| `login_timeout` | int | 60 | Login timeout |
| `autocommit` | bool | False | Autocommit mode |
| `as_dict` | bool | False | Return rows as dicts |
| `tds_version` | str | None | TDS version ("7.0" - "7.4") |
| `encryption` | str | None | Encryption level |
| `read_only` | bool | False | Read-only intent |

### Pool Parameters

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `min_size` | int | 1 | Minimum connections |
| `max_size` | int | 10 | Maximum connections |

---

## DB-API 2.0 Compliance

### Module Attributes

- `apilevel` = "2.0"
- `threadsafety` = 1
- `paramstyle` = "pyformat"

### Type Constructors

- `Date(year, month, day)`
- `Time(hour, minute, second)`
- `Timestamp(year, month, day, hour, minute, second)`
- `DateFromTicks(ticks)`
- `TimeFromTicks(ticks)`
- `TimestampFromTicks(ticks)`
- `Binary(data)`

---

## Future Enhancements

- [ ] Bulk copy (BCP) support
- [ ] MARS (Multiple Active Result Sets)
- [ ] Kerberos authentication
- [ ] Column encryption
- [ ] JSON type support
- [ ] Geospatial types
- [ ] Async native implementation (without thread pool)
- [ ] Windows authentication (SSPI)

---

## License

LGPL-2.1-or-later

---

## Credits

Inspired by pymssql (https://github.com/pymssql/pymssql)
