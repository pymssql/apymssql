#!/bin/bash
# Run tests using virtual environment

set -e

# Activate virtual environment
source .venv/bin/activate

# Run tests
echo "Running tests..."
python -m pytest tests/ -v

echo ""
echo "Tests completed!"
