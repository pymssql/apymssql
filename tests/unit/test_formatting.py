"""
Tests for parameter formatting utilities.
"""

import pytest

from apymssql.utils import format_param, format_query
from apymssql.types import NoParams


class TestFormatting:
    """Test parameter formatting utilities."""

    def test_format_param_none(self):
        assert format_param(None) == "NULL"

    def test_format_param_bool(self):
        assert format_param(True) == "1"
        assert format_param(False) == "0"

    def test_format_param_int(self):
        assert format_param(42) == "42"
        assert format_param(-123) == "-123"

    def test_format_param_float(self):
        assert format_param(3.14) == "3.14"

    def test_format_param_str(self):
        assert format_param("hello") == "'hello'"
        assert format_param("it's") == "'it''s'"  # Escaped quote

    def test_format_param_bytes(self):
        result = format_param(b"\x00\x01\x02")
        assert result.startswith("0x")

    def test_format_query_no_params(self):
        result = format_query("SELECT 1", NoParams)
        assert result == b"SELECT 1"

    def test_format_query_positional_params(self):
        result = format_query("SELECT * FROM users WHERE id = %s", (42,))
        assert result == b"SELECT * FROM users WHERE id = 42"

    def test_format_query_named_params(self):
        result = format_query(
            "SELECT * FROM users WHERE name = %(name)s",
            {"name": "Alice"}
        )
        assert result == b"SELECT * FROM users WHERE name = 'Alice'"
