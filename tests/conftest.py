"""
Pytest configuration file to set up mocks before any imports.

This file is automatically loaded by pytest before running tests.
It sets up mock dbutils and spark in __main__'s global namespace
so that src.xml_parse_work can import successfully.
"""

import sys
from unittest.mock import MagicMock

# Set up mock dbutils and spark in __main__ namespace
# This allows xml_parse_work.py to import without errors
import __main__

# Create mock objects
mock_dbutils = MagicMock()
mock_spark = MagicMock()

# Inject into __main__ so _init_globals() finds them
__main__.__dict__['dbutils'] = mock_dbutils
__main__.__dict__['spark'] = mock_spark

print("✓ conftest.py: Mock dbutils and spark injected into __main__ namespace")
print(f"✓ conftest.py: dbutils = {__main__.__dict__.get('dbutils')}")
print(f"✓ conftest.py: spark = {__main__.__dict__.get('spark')}")
