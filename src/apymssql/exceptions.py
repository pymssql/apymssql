"""
Exception hierarchy for apymssql.
Follows DB-API 2.0 specification (PEP-249).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    pass


class Warning(Exception):
    """Exception raised for important warnings like data truncation."""
    pass


class Error(Exception):
    """Base class for all apymssql errors."""
    pass


class InterfaceError(Error):
    """Error related to the database interface rather than the database itself."""
    pass


class DatabaseError(Error):
    """Error related to the database."""
    pass


class DataError(DatabaseError):
    """Error due to problems with the processed data (e.g. division by zero)."""
    pass


class OperationalError(DatabaseError):
    """Error related to database operation (e.g. connection failed)."""
    pass


class IntegrityError(DatabaseError):
    """Error when relational integrity is violated (e.g. foreign key)."""
    pass


class InternalError(DatabaseError):
    """Internal database error (e.g. cursor not valid anymore)."""
    pass


class ProgrammingError(DatabaseError):
    """Error due to programming errors (e.g. syntax error in SQL)."""
    pass


class NotSupportedError(DatabaseError):
    """Error when a method or database API is not supported."""
    pass


class TimeoutError(OperationalError):
    """Error when a database operation times out."""
    pass


class ConnectionError(OperationalError):
    """Error related to database connection."""
    pass


class ColumnsWithoutNamesError(InterfaceError):
    """Raised when as_dict=True but some columns have no names."""
    
    def __init__(self, columns_without_names: list[int]) -> None:
        self.columns_without_names = columns_without_names
        super().__init__(columns_without_names)
    
    def __str__(self) -> str:
        return (
            f"Specified as_dict=True and there are columns with no names: "
            f"{self.columns_without_names}"
        )


class MSSQLError(DatabaseError):
    """SQL Server specific error with detailed information."""
    
    def __init__(
        self,
        number: int = 0,
        severity: int = 0,
        state: int = 0,
        line: int = 0,
        message: str = "",
        server: str = "",
        procedure: str = "",
    ) -> None:
        self.number = number
        self.severity = severity
        self.state = state
        self.line = line
        self.message = message
        self.server = server
        self.procedure = procedure
        super().__init__(self._format_message())
    
    def _format_message(self) -> str:
        if self.procedure:
            return (
                f"SQL Server message {self.number}, severity {self.severity}, "
                f"state {self.state}, procedure {self.procedure}, line {self.line}:\n"
                f"{self.message}"
            )
        return (
            f"SQL Server message {self.number}, severity {self.severity}, "
            f"state {self.state}, line {self.line}:\n{self.message}"
        )
    
    def __repr__(self) -> str:
        return (
            f"MSSQLError(number={self.number}, severity={self.severity}, "
            f"state={self.state}, line={self.line})"
        )


# SQL Server error codes for specific exception types
PROGRAMMING_ERRORS = frozenset([
    102,    # Syntax error
    207,    # Invalid column name
    208,    # Invalid object name
    2812,   # Unknown procedure
    4104,   # Multi-part identifier could not be bound
])

INTEGRITY_ERRORS = frozenset([
    515,    # NULL insert
    547,    # FK constraint violation
    2601,   # Violate unique index
    2627,   # Violate UNIQUE KEY constraint
])


def classify_error(error: MSSQLError) -> DatabaseError:
    """Classify MSSQLError into appropriate DB-API exception type."""
    if error.number in PROGRAMMING_ERRORS:
        return ProgrammingError(str(error))
    if error.number in INTEGRITY_ERRORS:
        return IntegrityError(str(error))
    return error
