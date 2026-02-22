"""
Tests for type objects and enums.
"""

import pytest


class TestTypes:
    """Test type objects."""

    def test_db_api_types(self):
        from apymssql import STRING, BINARY, NUMBER, DATETIME, DECIMAL
        assert STRING == 1
        assert BINARY == 2
        assert NUMBER == 3
        assert DATETIME == 4
        assert DECIMAL == 5

    def test_db_type_enum(self):
        from apymssql import DBType
        assert DBType.VARCHAR == 39
        assert DBType.INT == 56
        assert DBType.DATETIME2 == 42

    def test_tds_version_enum(self):
        from apymssql import TDSVersion
        assert TDSVersion.V7_4 == 12

    def test_no_params_singleton(self):
        from apymssql import NoParams
        assert NoParams is not None
