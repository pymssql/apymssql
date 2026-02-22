"""
Utility functions for apymssql.
"""

from typing import Any

from apymssql.exceptions import ProgrammingError
from apymssql.types import NoParams


def format_param(value: Any) -> str:
    """
    Format a single parameter value for SQL.

    Args:
        value: The value to format.

    Returns:
        A string representation suitable for SQL.
    """
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, str):
        # Escape single quotes
        escaped = value.replace("'", "''")
        return f"'{escaped}'"
    if isinstance(value, bytes):
        # Convert to hex string
        hex_str = value.hex()
        return f"0x{hex_str}"
    if isinstance(value, bytearray):
        hex_str = value.hex()
        return f"0x{hex_str}"

    # datetime types
    import datetime
    if isinstance(value, datetime.datetime):
        return f"'{value.isoformat()}'"
    if isinstance(value, datetime.date):
        return f"'{value.isoformat()}'"
    if isinstance(value, datetime.time):
        return f"'{value.isoformat()}'"

    # decimal
    from decimal import Decimal
    if isinstance(value, Decimal):
        return str(value)

    # uuid
    import uuid
    if isinstance(value, uuid.UUID):
        return f"'{str(value)}'"

    # Default: convert to string and quote
    escaped = str(value).replace("'", "''")
    return f"'{escaped}'"


def format_query(operation: str, params: Any) -> bytes:
    """
    Format query with parameters.

    Supports %s and %(name)s style placeholders.

    Args:
        operation: SQL query string with placeholders.
        params: Parameters to substitute.

    Returns:
        Formatted query as bytes.
    """
    if params is NoParams or params is None:
        return operation.encode('utf-8')

    if isinstance(params, (list, tuple)):
        # Positional parameters (%s style)
        formatted = operation % tuple(format_param(p) for p in params)
    elif isinstance(params, dict):
        # Named parameters (%(name)s style)
        formatted = operation % {
            k: format_param(v) for k, v in params.items()
        }
    else:
        raise ProgrammingError(f"Invalid parameter type: {type(params)}")

    return formatted.encode('utf-8')
