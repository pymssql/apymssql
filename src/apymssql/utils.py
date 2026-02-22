"""
Utility functions for apymssql.
"""

import re
from typing import Any

from apymssql.exceptions import ProgrammingError
from apymssql.types import NoParams


def format_param(value: Any, use_n_prefix: bool = False) -> str:
    """
    Format a single parameter value for SQL.

    Args:
        value: The value to format.
        use_n_prefix: Whether to use N prefix for strings (Unicode).

    Returns:
        A string representation suitable for SQL.
    """
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, (bytes, bytearray)):
        # Convert to hex string (original behavior)
        hex_str = value.hex()
        return f"0x{hex_str}" if hex_str else ""
    if isinstance(value, str):
        # Escape single quotes
        escaped = value.replace("'", "''")
        prefix = "N'" if use_n_prefix else "'"
        return f"{prefix}{escaped}'"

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
    prefix = "N'" if use_n_prefix else "'"
    return f"{prefix}{escaped}'"


def _format_bytes_param(value: bytes) -> str:
    """Format a bytes value as SQL string (not hex)."""
    if len(value) == 0:
        return "''"
    escaped = value.decode('utf-8', errors='replace').replace("'", "''")
    return f"'{escaped}'"


def _format_in_clause(items: tuple, use_n_prefix: bool = False, treat_bytes_as_string: bool = False) -> str:
    """Format a tuple for use in an IN clause (no spaces)."""
    if not items:
        return "()"
    formatted = []
    for item in items:
        if isinstance(item, (list, tuple)):
            # Recursively handle nested tuples
            formatted.append(_format_in_clause(item, use_n_prefix, treat_bytes_as_string))
        elif treat_bytes_as_string and isinstance(item, (bytes, bytearray)):
            formatted.append(_format_bytes_param(item))
        else:
            formatted.append(format_param(item, use_n_prefix))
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


def format_query(operation: str, params: Any = NoParams) -> bytes:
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

    # Handle single value params (not in tuple/dict)
    if not isinstance(params, (list, tuple, dict)):
        # Handle bare percent in single value case
        operation = _handle_bare_percent(operation)
        # Single value - convert to appropriate format
        if isinstance(params, int):
            # Convert %s to %d for integers
            operation = operation.replace('%s', '%d')
            formatted = operation % params
        elif isinstance(params, bytes):
            # Treat bytes as string
            formatted = operation % _format_bytes_param(params)
        elif isinstance(params, str):
            # Wrap in tuple for processing
            params = (params,)
            formatted = operation % tuple(format_param(p, use_n_prefix=True) for p in params)
        else:
            # Wrap in tuple for processing
            params = (params,)
            formatted = operation % tuple(format_param(p, use_n_prefix=True) for p in params)
        return formatted.encode('utf-8')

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
                    # Replace %s with IN clause (with N prefix for strings, treat bytes as string)
                    in_clause = _format_in_clause(val, use_n_prefix=True, treat_bytes_as_string=True)
                    operation = operation[:match.start()] + in_clause + operation[match.end():]
                    used_indices.add(idx)

        # Build formatted values for remaining params
        for idx, p in enumerate(params):
            if idx in used_indices:
                continue
            if isinstance(p, int):
                formatted_values.append(p)  # Pass raw int for %d
            elif isinstance(p, bytes):
                formatted_values.append(_format_bytes_param(p))  # Treat bytes as string
            else:
                formatted_values.append(format_param(p, use_n_prefix=True))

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
                    in_clause = _format_in_clause(val, use_n_prefix=True, treat_bytes_as_string=True)
                    operation = re.sub(pattern, in_clause, operation)

        # Named parameters - use N prefix for strings
        formatted_values = {}
        for k, v in params.items():
            if isinstance(v, int):
                formatted_values[k] = v  # Pass raw int
            elif isinstance(v, (list, tuple)):
                # Skip - already handled above
                continue
            elif isinstance(v, bytes):
                formatted_values[k] = _format_bytes_param(v)  # Treat bytes as string
            else:
                formatted_values[k] = format_param(v, use_n_prefix=True)
        formatted = operation % formatted_values
    else:
        raise ProgrammingError(f"Invalid parameter type: {type(params)}")

    return formatted.encode('utf-8')
