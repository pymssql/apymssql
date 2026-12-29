"""
Type definitions and constants for apymssql.
DB-API type objects and SQL Server type mappings.
"""

from __future__ import annotations

import datetime
from enum import IntEnum
from typing import Any


class datetime2(datetime.datetime):
    """
    A datetime that is sent with microseconds, as DATETIME2 accepts.

    A plain datetime is sent with milliseconds, as DATETIME accepts, unless the connection
    was opened with use_datetime2.

    Example:
        >>> value = apymssql.datetime2(2024, 1, 2, 3, 4, 5, 123456)
        >>> cursor.execute("INSERT INTO t (d2) VALUES (%s)", (value,))
    """


class DBType(IntEnum):
    """SQL Server data types (from db-lib)."""
    # Character types
    CHAR = 47
    VARCHAR = 39
    TEXT = 35
    
    # Binary types
    BINARY = 45
    VARBINARY = 37
    IMAGE = 34
    
    # Numeric types
    BIT = 50
    TINYINT = 48
    SMALLINT = 52
    INT = 56
    BIGINT = 127
    REAL = 59
    FLOAT = 62
    DECIMAL = 106
    NUMERIC = 108
    
    # Money types
    SMALLMONEY = 122
    MONEY = 60
    
    # Date/time types
    SMALLDATETIME = 58
    DATETIME = 61
    DATE = 40
    TIME = 41
    DATETIME2 = 42
    DATETIMEOFFSET = 43
    
    # Other types
    UNIQUEIDENTIFIER = 36
    SQL_VARIANT = 98
    XML = 241
    
    # Null type indicator
    INTN = 38
    BITN = 104
    FLT8 = 62
    FLT4 = 59
    DATETIMN = 111
    MONEYN = 110


class TDSVersion(IntEnum):
    """TDS protocol versions."""
    V4_2 = 4
    V5_0 = 7
    V7_0 = 8
    V7_1 = 9
    V7_2 = 10
    V7_3 = 11
    V7_4 = 12


class EncryptionLevel(IntEnum):
    """TDS encryption levels."""
    DEFAULT = 0
    OFF = 1
    REQUEST = 2
    REQUIRE = 3


# DB-API type objects
class TypeObject:
    """DB-API type object for type comparison."""
    
    def __init__(self, value: int, name: str) -> None:
        self._value = value
        self._name = name
    
    def __eq__(self, other: object) -> bool:
        if isinstance(other, TypeObject):
            return self._value == other._value
        return bool(other == self._value)
    
    def __repr__(self) -> str:
        return f"<DB-API type: {self._name}>"


# DB-API standard type objects
STRING = TypeObject(1, "STRING")
BINARY = TypeObject(2, "BINARY")
NUMBER = TypeObject(3, "NUMBER")
DATETIME = TypeObject(4, "DATETIME")
DECIMAL = TypeObject(5, "DECIMAL")

# Row format constants
ROW_FORMAT_TUPLE = 1
ROW_FORMAT_DICT = 2


def python_type_to_db_type(value: Any) -> int:
    """
    Map Python type to SQL Server type.
    
    Args:
        value: Python value to determine type for.
        
    Returns:
        SQL Server type constant.
    """
    if value is None:
        return DBType.VARCHAR
    
    py_type = type(value)
    
    if py_type is bool:
        return DBType.BIT
    if py_type is int:
        if -2147483648 <= value <= 2147483647:
            return DBType.INT
        return DBType.BIGINT
    if py_type is float:
        return DBType.FLOAT
    if py_type is str:
        return DBType.VARCHAR
    if py_type is bytes:
        return DBType.VARBINARY
    if py_type is bytearray:
        return DBType.VARBINARY
    
    # datetime types
    import datetime
    if py_type is datetime.date:
        return DBType.DATE
    if py_type is datetime.time:
        return DBType.TIME
    if py_type is datetime.datetime:
        return DBType.DATETIME2
    
    # decimal
    from decimal import Decimal
    if py_type is Decimal:
        return DBType.DECIMAL
    
    # uuid
    import uuid
    if py_type is uuid.UUID:
        return DBType.UNIQUEIDENTIFIER
    
    # Default to varchar for unknown types
    return DBType.VARCHAR


def db_type_to_python_type(db_type: int) -> type:
    """
    Map SQL Server type to Python type.
    
    Args:
        db_type: SQL Server type constant.
        
    Returns:
        Python type.
    """
    type_map = {
        DBType.BIT: bool,
        DBType.TINYINT: int,
        DBType.SMALLINT: int,
        DBType.INT: int,
        DBType.BIGINT: int,
        DBType.REAL: float,
        DBType.FLOAT: float,
        DBType.CHAR: str,
        DBType.VARCHAR: str,
        DBType.TEXT: str,
        DBType.BINARY: bytes,
        DBType.VARBINARY: bytes,
        DBType.IMAGE: bytes,
        DBType.DATE: "datetime.date",
        DBType.TIME: "datetime.time",
        DBType.SMALLDATETIME: "datetime.datetime",
        DBType.DATETIME: "datetime.datetime",
        DBType.DATETIME2: "datetime.datetime",
        DBType.DATETIMEOFFSET: "datetime.datetime",
        DBType.DECIMAL: "decimal.Decimal",
        DBType.NUMERIC: "decimal.Decimal",
        DBType.UNIQUEIDENTIFIER: "uuid.UUID",
    }
    return type_map.get(db_type, str)


# Parameter style
PARAM_STYLE = "pyformat"  # Use %s or %(name)s style placeholders

# Singleton for parameterless queries
class _NoParamsType:
    """Sentinel for queries without parameters."""
    _instance = None
    
    def __new__(cls) -> "_NoParamsType":
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance
    
    def __repr__(self) -> str:
        return "NoParams"


NoParams = _NoParamsType()
