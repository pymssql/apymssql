"""
Tests for exception hierarchy.
"""

import pytest


class TestExceptions:
    """Test exception hierarchy."""

    def test_warning_is_exception(self):
        from apymssql import Warning
        assert issubclass(Warning, Exception)

    def test_error_is_exception(self):
        from apymssql import Error
        assert issubclass(Error, Exception)

    def test_database_error_hierarchy(self):
        from apymssql import (
            DatabaseError, DataError, IntegrityError,
            InternalError, OperationalError, ProgrammingError, NotSupportedError,
            Error
        )
        assert issubclass(DatabaseError, Error)
        assert issubclass(DataError, DatabaseError)
        assert issubclass(IntegrityError, DatabaseError)
        assert issubclass(InternalError, DatabaseError)
        assert issubclass(OperationalError, DatabaseError)
        assert issubclass(ProgrammingError, DatabaseError)
        assert issubclass(NotSupportedError, DatabaseError)

    def test_interface_error(self):
        from apymssql import InterfaceError, Error
        assert issubclass(InterfaceError, Error)

    def test_mssql_error(self):
        from apymssql import MSSQLError
        err = MSSQLError(
            number=102,
            severity=15,
            state=1,
            line=1,
            message="Syntax error",
        )
        assert err.number == 102
        assert err.severity == 15
        assert "102" in str(err)
