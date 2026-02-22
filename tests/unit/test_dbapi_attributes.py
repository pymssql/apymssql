"""
Tests for DB-API 2.0 module attributes.
"""

import pytest


class TestDBAPIAttributes:
    """Test DB-API 2.0 module attributes."""

    def test_apilevel(self):
        import apymssql
        assert apymssql.apilevel == "2.0"

    def test_threadsafety(self):
        import apymssql
        assert apymssql.threadsafety == 1

    def test_paramstyle(self):
        import apymssql
        assert apymssql.paramstyle == "pyformat"

    def test_version(self):
        import apymssql
        assert hasattr(apymssql, "__version__")
        assert apymssql.__version__ == "1.0.0"
