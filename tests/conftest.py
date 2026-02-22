"""Pytest configuration for apymssql tests."""

import os
import pytest

import apymssql


def pytest_addoption(parser):

    a = parser.addoption
    a("--apymssql-server", dest="apymssql_server",
        default=os.environ.get('APYMSSQL_TEST_SERVER', 'localhost'),
        help="MSSQL server host to use for tests"
    )
    a("--apymssql-port", dest="apymssql_port", type=int,
        default=os.environ.get('APYMSSQL_TEST_PORT', 1433),
        help="MSSQL server port to use for tests"
    )
    a("--apymssql-username", dest="apymssql_username",
        default=os.environ.get('APYMSSQL_TEST_USERNAME', 'sa'),
        help="MSSQL server username to use for tests"
    )
    a("--apymssql-password", dest="apymssql_password",
        default=os.environ.get('APYMSSQL_TEST_PASSWORD', 'sqlServerPassw0rd'),
        help="MSSQL server password to use for tests"
    )
    a("--apymssql-database", dest="apymssql_database",
        default=os.environ.get('APYMSSQL_TEST_DATABASE', 'tempdb'),
        help="Database to use for tests"
    )
    a("--apymssql-ipaddress", dest="apymssql_ipaddress",
        default=os.environ.get('APYMSSQL_TEST_IPADDRESS', '127.0.0.1'),
        help="Test MSSQL server IP address"
    )
    a("--apymssql-instance", dest="apymssql_instance",
        default=os.environ.get('APYMSSQL_TEST_INSTANCE', ''),
        help="MSSQL server host to use for tests"
    )


def pytest_configure(config):
    """Configure pytest."""
    ## Initialize config from environment
    #config.server = os.getenv("PYMSSQL_TEST_SERVER", "localhost")
    #config.port = int(os.getenv("PYMSSQL_TEST_PORT", "1433"))
    #config.user = os.getenv("PYMSSQL_TEST_USERNAME", "sa")
    #config.password = os.getenv("PYMSSQL_TEST_PASSWORD", "sqlServerPassw0rd")
    #config.database = os.getenv("PYMSSQL_TEST_DATABASE", "tempdb")
    #config.ipaddress = os.getenv("PYMSSQL_TEST_IPADDRESS", "127.0.0.1")
    #config.instance = os.getenv("PYMSSQL_TEST_INSTANCE", "")

    # Register markers
    config.addinivalue_line(
        "markers", "mssql_server_required: Tests requiring MSSQL server"
    )
    config.addinivalue_line(
        "markers", "slow: Slow running tests"
    )
    config.addinivalue_line(
        "markers", "asyncio: Async tests"
    )


# Fixtures
@pytest.fixture
def sync_conn(pytestconfig):
    """
    Create a sync connection for testing.
    """
    #print("A"*100)
    #print(f"{pytestconfig.args=}")
    #print(f"{dir(pytestconfig.option)=}")
    #print(f"{dir(pytestconfig)=}")
    conn = apymssql.connect(
            server=pytestconfig.getoption('apymssql_server'),
            port=pytestconfig.getoption('apymssql_port'),
            user=pytestconfig.getoption('apymssql_username'),
            password=pytestconfig.getoption('apymssql_password'),
            database=pytestconfig.getoption('apymssql_database'),
            )
    yield conn
    conn.close()


@pytest.fixture
async def async_conn(pytestconfig):
    """
    Create an async connection for testing.
    """
    conn = await apymssql.async_connect(
            server=pytestconfig.getoption('apymssql_server'),
            port=pytestconfig.getoption('apymssql_port'),
            user=pytestconfig.getoption('apymssql_username'),
            password=pytestconfig.getoption('apymssql_password'),
            database=pytestconfig.getoption('apymssql_database'),
            )
    yield conn
    await conn.close()
