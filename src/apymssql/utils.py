"""
Utility functions for apymssql.
"""

import datetime
import decimal
import functools
import re
import uuid
from collections.abc import Awaitable, Callable, Coroutine, Sequence
from typing import Any

from apymssql.exceptions import InterfaceError, ProgrammingError
from apymssql.types import EncryptionLevel, NoParams, TDSVersion, datetime2

# Enough for a page of 100 rows, because the end is only noticed when a row is missing.
# More rows gain less than 5%, and delay execute() when a large result is not needed.
DEFAULT_READ_AHEAD_COUNT = 101


_TDS_VERSIONS = {
    "7.0": TDSVersion.V7_0,
    "7.1": TDSVersion.V7_1,
    "7.2": TDSVersion.V7_2,
    "7.3": TDSVersion.V7_3,
    "7.4": TDSVersion.V7_4,
}

_ENCRYPTION_LEVELS = {
    "default": EncryptionLevel.DEFAULT,
    "off": EncryptionLevel.OFF,
    "request": EncryptionLevel.REQUEST,
    "require": EncryptionLevel.REQUIRE,
}


def parse_tds_version(version: str | None) -> int:
    """Return the constant for a TDS version such as "7.4", the default."""
    try:
        return _TDS_VERSIONS[version or "7.4"]
    except KeyError:
        raise InterfaceError(
            f"Unknown tds_version {version!r}; use one of {', '.join(_TDS_VERSIONS)}"
        ) from None


def parse_encryption(encryption: str | None) -> int | None:
    """Return the constant for an encryption level such as "require"."""
    if encryption is None:
        return None
    try:
        return _ENCRYPTION_LEVELS[encryption]
    except KeyError:
        raise InterfaceError(
            f"Unknown encryption {encryption!r}; use one of {', '.join(_ENCRYPTION_LEVELS)}"
        ) from None


def commit_transaction(tds: Any) -> None:
    """Commit and start a new transaction, also if committing fails."""
    with tds.lock:
        try:
            tds.execute_sql(b"COMMIT TRAN; IF @@TRANCOUNT = 0 BEGIN TRAN")
        except Exception:
            try:
                tds.execute_sql(b"IF @@TRANCOUNT = 0 BEGIN TRAN")
            except Exception:
                pass  # The first error says more
            raise


def rollback_transaction(tds: Any) -> None:
    """Roll back and start a new transaction; an error may have ended the old one."""
    tds.execute_sql(b"IF @@TRANCOUNT > 0 ROLLBACK TRAN; BEGIN TRAN")


class AwaitableContext(Coroutine):
    """
    A coroutine that also works with "async with".

    "await" returns the result of the coroutine; "async with" also calls release with it
    at the end.
    """

    def __init__(
        self, coroutine: Coroutine, release: Callable[[Any], Awaitable[None]],
    ) -> None:
        self._coroutine = coroutine
        self._release = release
        self._result: Any = None

    def send(self, value: Any) -> Any:
        return self._coroutine.send(value)

    def throw(self, *args: Any) -> Any:
        return self._coroutine.throw(*args)

    def close(self) -> None:
        self._coroutine.close()

    def __await__(self):
        return self._coroutine.__await__()

    async def __aenter__(self) -> Any:
        self._result = await self._coroutine
        return self._result

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        await self._release(self._result)


def without_zero_offset(value: datetime.datetime) -> datetime.datetime:
    """Remove a UTC offset of zero, because DATETIME does not accept any offset."""
    return value if value.utcoffset() else value.replace(tzinfo=None)


def _datetime_text(value: datetime.datetime, use_datetime2: bool = False) -> str:
    """
    Return the SQL literal of a datetime.

    DATETIME does not accept text with more than 3 decimals. So microseconds are cut off,
    except for use_datetime2, for datetime2 objects, and for values with an offset, which
    DATETIME does not accept anyway.
    """
    if value.tzinfo is not None:
        value = without_zero_offset(value)
    text = value.isoformat()
    if (value.microsecond and not use_datetime2 and value.tzinfo is None
            and not isinstance(value, datetime2)):
        text = text[:23]
    return f"'{text}'"


def _plain_datetime_text(value: datetime.datetime) -> str:
    """Do the work of _datetime_text() faster, for exactly the type datetime."""
    if value.tzinfo is not None:
        return _datetime_text(value)
    return f"'{value.isoformat()[:23]}'"  # Without microseconds it is shorter


def format_param(
    value: Any, use_n_prefix: bool = False, use_datetime2: bool = False,
) -> str:
    """
    Format a single parameter value for SQL.

    Args:
        value: The value to format.
        use_n_prefix: Whether to use N prefix for strings (Unicode).
        use_datetime2: Whether to send datetimes with microseconds.

    Returns:
        A string representation suitable for SQL.
    """
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return f"0x{value.hex()}"
    if isinstance(value, str):
        # Escape single quotes
        escaped = value.replace("'", "''")
        prefix = "N'" if use_n_prefix else "'"
        return f"{prefix}{escaped}'"

    # datetime types
    if isinstance(value, datetime.datetime):
        return _datetime_text(value, use_datetime2)
    if isinstance(value, datetime.date):
        return f"'{value.isoformat()}'"
    if isinstance(value, datetime.time):
        return f"'{value.isoformat()}'"

    # decimal
    if isinstance(value, decimal.Decimal):
        return str(value)

    # uuid
    if isinstance(value, uuid.UUID):
        return f"'{str(value)}'"

    # Default: convert to string and quote
    escaped = str(value).replace("'", "''")
    prefix = "N'" if use_n_prefix else "'"
    return f"{prefix}{escaped}'"


def _format_in_clause(
    items: tuple, use_n_prefix: bool = False, use_datetime2: bool = False,
) -> str:
    """Format a tuple for use in an IN clause (no spaces)."""
    if not items:
        return "()"
    formatted = []
    for item in items:
        if isinstance(item, (list, tuple)):
            # Recursively handle nested tuples
            formatted.append(_format_in_clause(item, use_n_prefix, use_datetime2))
        else:
            formatted.append(format_param(item, use_n_prefix, use_datetime2))
    return "(" + ",".join(formatted) + ")"


def _handle_bare_percent(operation: str) -> str:
    """Handle bare percent signs (not followed by format specifier)."""
    # Find % that is not followed by a valid format specifier
    result = []
    i = 0
    while i < len(operation):
        if operation[i] == '%' and i + 1 < len(operation):
            next_char = operation[i + 1]
            # If next char is not a valid format specifier, treat as literal %
            if next_char not in 'sd()%':
                # This is a bare percent - escape it
                result.append('%%')
                i += 1
                continue
        result.append(operation[i])
        i += 1
    return ''.join(result)


def _transform_operation(operation: str, params: Any) -> str:
    """
    Transform the operation string based on parameter types.

    Handles:
    - Converting %s to %d for integer values
    - Handling bare % (not followed by format spec)
    """
    # Handle bare percent first
    operation = _handle_bare_percent(operation)

    # Find all format specifiers and their positions
    # Pattern matches: %s, %d, %(name)s, %(name)d, %%
    pattern = r'(%(?:\([^)]+\)[sd]|%|[sd]))'
    matches = list(re.finditer(pattern, operation))

    if not matches:
        return operation

    # Build transformed operation
    result = []
    last_end = 0

    for match in matches:
        spec = match.group(1)
        start = match.start()
        result.append(operation[last_end:start])

        if spec == '%%':
            # Escaped percent - keep as is
            result.append('%%')
        else:
            # Check if this spec corresponds to an int param
            is_named = spec.startswith('%(')

            if is_named:
                # Named parameter - extract key
                key_match = re.match(r'%\(([^)]+)\)([sd])', spec)
                if key_match:
                    key, spec_type = key_match.groups()
                    if key in params:
                        val = params[key]
                        if isinstance(val, int) and spec_type == 's':
                            # Convert %s to %d for integers
                            result.append(f'%({key})d')
                        else:
                            result.append(spec)
                    else:
                        result.append(spec)
                else:
                    result.append(spec)
            else:
                # Positional parameter
                idx = len([m for m in matches[:matches.index(match)] if m.group(1) != '%%'])
                if idx < len(params):
                    val = params[idx]
                    if isinstance(val, int) and spec == '%s':
                        result.append('%d')
                    else:
                        result.append(spec)
                else:
                    result.append(spec)

        last_end = match.end()

    result.append(operation[last_end:])
    return ''.join(result)


def _check_params_count(operation: str, params: tuple) -> None:
    """Check that the number of params matches the number of placeholders."""
    # Count actual % specifiers (not %%)
    spec_count = len(re.findall(r'%[sd](?!\()', operation))

    if len(params) < spec_count:
        raise ValueError('more placeholders in sql than params available')


# How format_query() formats the usual types. Only for exactly these types: a subclass can
# behave differently.
_FORMATTERS: dict[type, Callable[[Any], str]] = {
    str: lambda value: "N'" + value.replace("'", "''") + "'",
    int: str,
    float: str,
    bool: lambda value: "1" if value else "0",
    type(None): lambda value: "NULL",
    decimal.Decimal: str,
    datetime.datetime: _plain_datetime_text,
    datetime2: _datetime_text,
    datetime.date: lambda value: f"'{value.isoformat()}'",
    datetime.time: lambda value: f"'{value.isoformat()}'",
    bytes: lambda value: f"0x{value.hex()}",
    uuid.UUID: lambda value: f"'{value}'",
}
_FORMATTERS_DATETIME2 = {
    **_FORMATTERS, datetime.datetime: lambda value: _datetime_text(value, True),
}
_MAX_SPLIT_LENGTH = 16384  # Longer statements are not kept in memory


@functools.lru_cache(maxsize=128)
def _split_operation(operation: str) -> tuple[str, ...] | None:
    """Split a statement at each %s; return None if it has any other percent sign."""
    pieces = operation.split("%s")
    return None if any("%" in piece for piece in pieces) else tuple(pieces)


def _format_simple(
    operation: str, params: Sequence[Any], use_datetime2: bool = False,
) -> bytes | None:
    """Do the work of format_query() for usual statements; return None for others."""
    if len(operation) > _MAX_SPLIT_LENGTH:
        return None
    pieces = _split_operation(operation)
    if pieces is None or len(pieces) != len(params) + 1:
        return None
    formatters = _FORMATTERS_DATETIME2 if use_datetime2 else _FORMATTERS
    parts = [pieces[0]]
    for value, piece in zip(params, pieces[1:]):
        formatter = formatters.get(type(value))
        if formatter is None:
            return None
        parts.append(formatter(value))
        parts.append(piece)
    return "".join(parts).encode("utf-8")


def format_query(
    operation: str, params: Any = NoParams, use_datetime2: bool = False,
) -> bytes:
    """
    Format query with parameters.

    Supports %s and %(name)s style placeholders.

    Args:
        operation: SQL query string with placeholders.
        params: Parameters to substitute.
        use_datetime2: Whether to send datetimes with microseconds.

    Returns:
        Formatted query as bytes.
    """
    if params is NoParams or params is None:
        return operation.encode('utf-8')

    # Handle single value params (not in tuple/dict)
    if not isinstance(params, (list, tuple, dict)):
        # Handle bare percent in single value case
        operation = _handle_bare_percent(operation)
        # Single value - convert to appropriate format
        if isinstance(params, int):
            # Convert %s to %d for integers
            operation = operation.replace('%s', '%d')
            formatted = operation % params
        elif isinstance(params, str):
            # Wrap in tuple for processing
            params = (params,)
            formatted = operation % tuple(
                format_param(p, use_n_prefix=True, use_datetime2=use_datetime2) for p in params)
        else:
            # Wrap in tuple for processing
            params = (params,)
            formatted = operation % tuple(
                format_param(p, use_n_prefix=True, use_datetime2=use_datetime2) for p in params)
        return formatted.encode('utf-8')

    if type(operation) is str and type(params) in (tuple, list):
        simple = _format_simple(operation, params, use_datetime2)
        if simple is not None:
            return simple

    # Transform operation based on param types
    operation = _transform_operation(operation, params)

    if isinstance(params, (list, tuple)):
        # Check for too many/few params
        _check_params_count(operation, params)

        # Check for IN clause pattern - handle tuples specially
        # Find %s placeholders that correspond to tuple params
        formatted_values = []
        used_indices = set()

        # Find all %s placeholders
        s_placeholders = list(re.finditer(r'%s', operation))

        for idx, match in enumerate(s_placeholders):
            if idx < len(params):
                val = params[idx]
                if isinstance(val, (list, tuple)):
                    # Replace %s with IN clause (with N prefix for strings)
                    in_clause = _format_in_clause(
                        val, use_n_prefix=True, use_datetime2=use_datetime2)
                    operation = operation[:match.start()] + in_clause + operation[match.end():]
                    used_indices.add(idx)

        # Build formatted values for remaining params
        for idx, p in enumerate(params):
            if idx in used_indices:
                continue
            if isinstance(p, int):
                formatted_values.append(p)  # Pass raw int for %d
            else:
                formatted_values.append(
                    format_param(p, use_n_prefix=True, use_datetime2=use_datetime2))

        formatted = operation % tuple(formatted_values)
    elif isinstance(params, dict):
        # Check for missing dict param
        named_params = re.findall(r'%\(([^)]+)\)[sd]', operation)
        for name in named_params:
            if name not in params:
                raise ValueError('params dictionary did not contain value for placeholder')

        # Check for tuple values in dict (IN clauses) - handle both %s and %d
        for name, val in params.items():
            if isinstance(val, (list, tuple)):
                # Replace both %(name)s and %(name)d with IN clause
                for spec in ['s', 'd']:
                    pattern = rf'%\({name}\){spec}'
                    in_clause = _format_in_clause(
                        val, use_n_prefix=True, use_datetime2=use_datetime2)
                    operation = re.sub(pattern, in_clause, operation)

        # Named parameters - use N prefix for strings
        formatted_values = {}
        for k, v in params.items():
            if isinstance(v, int):
                formatted_values[k] = v  # Pass raw int
            elif isinstance(v, (list, tuple)):
                # Skip - already handled above
                continue
            else:
                formatted_values[k] = format_param(
                    v, use_n_prefix=True, use_datetime2=use_datetime2)
        formatted = operation % formatted_values
    else:
        raise ProgrammingError(f"Invalid parameter type: {type(params)}")

    return formatted.encode('utf-8')
