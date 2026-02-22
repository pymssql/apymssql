"""
Tests that all expected exports are available.
"""

import pytest


class TestImports:
    """Test that all expected exports are available."""

    def test_sync_imports(self):
        import apymssql

        # Connection and cursor
        assert hasattr(apymssql, "Connection")
        assert hasattr(apymssql, "Cursor")
        assert hasattr(apymssql, "connect")

    def test_async_imports(self):
        import apymssql

        assert hasattr(apymssql, "AsyncConnection")
        assert hasattr(apymssql, "AsyncCursor")
        assert hasattr(apymssql, "async_connect")
        assert hasattr(apymssql, "create_pool")
        assert hasattr(apymssql, "ConnectionPool")

    def test_exception_imports(self):
        import apymssql

        for exc_name in [
            "Warning", "Error", "InterfaceError", "DatabaseError",
            "DataError", "OperationalError", "IntegrityError",
            "InternalError", "ProgrammingError", "NotSupportedError"
        ]:
            assert hasattr(apymssql, exc_name)
