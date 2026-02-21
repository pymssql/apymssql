"""Pytest configuration for apymssql tests."""

import pytest


def pytest_configure(config):
    """Configure pytest with asyncio mode."""
    config.addinivalue_line(
        "markers", "asyncio: mark test as async"
    )
