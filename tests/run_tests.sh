#!/bin/bash

# XML Parser Test Runner Script
# This script runs pytest tests for the XML parsing module

set -e  # Exit on error

echo "============================================================"
echo "XML Parser Test Suite"
echo "============================================================"
echo ""

# Change to project root directory
cd /Workspace/Users/bhanulatha.vaddadhi@gmail.com/GEHC_XML

# Install pytest if not available
echo "Checking pytest installation..."
if ! python -m pytest --version &> /dev/null; then
    echo "Installing pytest..."
    pip install pytest -q
else
    echo "pytest is already installed"
fi

echo ""
echo "============================================================"
echo "Running Tests"
echo "============================================================"
echo ""

# Run pytest with options:
# -v: verbose output
# -s: show print statements
# -p no:cacheprovider: disable cache (avoids /Workspace write issues)
# --tb=short: shorter traceback format
# Optional: remove -x to run all tests even if one fails

python -m pytest tests/xml_parser_test.py \
    -v \
    -s \
    -p no:cacheprovider \
    --tb=short \
    "$@"

EXIT_CODE=$?

echo ""
echo "============================================================"
if [ $EXIT_CODE -eq 0 ]; then
    echo "✓ All Tests PASSED"
else
    echo "✗ Tests FAILED (Exit Code: $EXIT_CODE)"
fi
echo "============================================================"

exit $EXIT_CODE
