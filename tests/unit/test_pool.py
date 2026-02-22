"""
Unit tests for connection pool (without real database connection).
"""

import pytest

# Check if Cython module is available
try:
    from apymssql import _tds
    CYTHON_AVAILABLE = True
except ImportError:
    CYTHON_AVAILABLE = False


requires_cython = pytest.mark.skipif(
    not CYTHON_AVAILABLE,
    reason="Requires compiled Cython module (FreeTDS)"
)


class TestConnectionPool:
    """Test connection pool unit tests."""

    @requires_cython
    @pytest.mark.asyncio
    async def test_pool_creation(self):
        from apymssql.pool import ConnectionPool

        pool = ConnectionPool(
            server="localhost",
            user="test",
            password="test",
            min_size=1,
            max_size=5,
        )

        assert pool._min_size == 1
        assert pool._max_size == 5
        assert pool.size == 0
        assert not pool.closed

    @requires_cython
    @pytest.mark.asyncio
    async def test_pool_context_manager(self):
        from apymssql.pool import ConnectionPool

        pool = ConnectionPool(
            server="localhost",
            user="test",
            password="test",
            min_size=0,
            max_size=1,
        )

        # Pool should work as context manager
        assert not pool.closed
