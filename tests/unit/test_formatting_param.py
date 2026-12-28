"""
Tests for parameter formatting utilities.
"""

import pytest

from apymssql.utils import format_param



def test_format_param_none():
    assert format_param(None) == "NULL"


def test_format_param_bool():
    assert format_param(True) == "1"
    assert format_param(False) == "0"


@pytest.mark.parametrize('val', (0, 13, 4294967295, 0xffffffff))
def test_format_param_int(val):
    assert format_param(val) == f"{val}"


@pytest.mark.parametrize('val', (0., .13, 3.1415, -2.718281828, 9999.11))
def test_format_param_float(val):
    assert format_param(val) == f"{val}"


def test_format_param_str():
    assert format_param("hello") == "'hello'"
    assert format_param("it's") == "'it''s'"  # Escaped quote


@pytest.mark.parametrize('val, expected', ((b"\x00\x01\x02", "0x000102"),
                                           (b"", "0x")))
def test_format_param_bytes(val, expected):
    assert format_param(val) == expected
