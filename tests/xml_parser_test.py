"""
Unit tests for XML parsing module (src/xml_parse_work.py)

All tests run against actual XML files from the configured volume path.
Each test validates one function across all files and reports which files passed/failed.
"""

import os
import pytest
import xml.etree.ElementTree as ET
from unittest.mock import MagicMock, patch


VOLUME_PATH = os.environ.get("XML_INPUT_PATH")

if not VOLUME_PATH:
    raise ValueError("XML_INPUT_PATH environment variable must be set. Run tests via the Test Report Generator notebook.")


@pytest.fixture(scope="session")
def all_xml_files():
    """Get XML files from environment variable (discovered by notebook)"""
    import json
    
    xml_files_json = os.environ.get('XML_FILES_JSON', '[]')
    
    try:
        xml_files = json.loads(xml_files_json)
        
        if not xml_files:
            pytest.skip(f"No XML files found - JSON was empty")
        
        print(f"✓ Loaded {len(xml_files)} XML files from environment")
        for name, _ in xml_files:
            print(f"  • {name}")
        
        return xml_files
    except Exception as e:
        pytest.skip(f"Cannot parse XML file list from environment: {e}")


@pytest.fixture
def load_xml_file():
    """Fixture to load any XML file from volume as bytes"""
    def _loader(filepath):
        if filepath.startswith('dbfs:'):
            filepath = filepath[5:]
        
        try:
            with open(filepath, 'rb') as f:
                return f.read()
        except FileNotFoundError:
            pytest.skip(f"File not found: {filepath}")
    return _loader


# ============================================================================
# FUNCTION TEST 0: discover_xml_files
# ============================================================================

class TestDiscoverXmlFilesFunction:
    """Test discover_xml_files function"""
    
    def test_discover_xml_files(self, all_xml_files):
        """Test that discover_xml_files can find XML files in volume"""
        # Create mock dbutils with mock file listing
        mock_dbutils = MagicMock()
        mock_spark = MagicMock()
        
        # Convert all_xml_files to mock fs items
        mock_items = []
        for filename, filepath in all_xml_files:
            mock_item = MagicMock()
            mock_item.name = filename
            mock_item.path = filepath if filepath.startswith('dbfs:') else f'dbfs:{filepath}'
            mock_item.isDir.return_value = False
            mock_items.append(mock_item)
        
        mock_dbutils.fs.ls.return_value = mock_items
        
        with patch('src.xml_parse_work.dbutils', mock_dbutils), \
             patch('src.xml_parse_work.spark', mock_spark):
            from src.xml_parse_work import discover_xml_files
            
            discovered_files = discover_xml_files(VOLUME_PATH)
            
            assert discovered_files is not None
            assert isinstance(discovered_files, list)
            assert len(discovered_files) > 0
            
            print(f"  ✓ Discovered {len(discovered_files)} XML files")
            for file_path in discovered_files[:5]:
                print(f"    • {file_path.split('/')[-1]}")


# ============================================================================
# FUNCTION TEST 1: parse_xml
# ============================================================================

class TestParseXmlFunction:
    """Test parse_xml function with all actual volume files"""
    
    def test_parse_xml_all_files(self, all_xml_files, load_xml_file):
        """Test that parse_xml can parse all volume files"""
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', MagicMock()):
            from src.xml_parse_work import parse_xml
            
            failures = []
            
            for filename, filepath in all_xml_files:
                raw_bytes = load_xml_file(filepath)
                try:
                    root = parse_xml(raw_bytes)
                    assert root is not None
                    assert root.tag is not None
                    print(f"  ✓ {filename}")
                except Exception as e:
                    error_msg = str(e)
                    failures.append((filename, error_msg))
                    print(f"  ✗ {filename}: {error_msg[:100]}")
            
            if failures:
                failure_details = "\n".join([
                    f"  • {filename}: {error[:150]}"
                    for filename, error in failures
                ])
                pytest.fail(
                    f"\n\n❌ {len(failures)} file(s) failed parse_xml:\n{failure_details}\n"
                )


# ============================================================================
# FUNCTION TEST 2: detect_xml_type
# ============================================================================

class TestDetectXmlTypeFunction:
    """Test detect_xml_type function with all actual volume files"""
    
    def test_detect_xml_type_all_files(self, all_xml_files, load_xml_file):
        """Test that detect_xml_type can detect type for all parseable files"""
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', MagicMock()):
            from src.xml_parse_work import parse_xml, detect_xml_type
            
            failures = []
            
            for filename, filepath in all_xml_files:
                raw_bytes = load_xml_file(filepath)
                try:
                    root = parse_xml(raw_bytes)
                    xml_type = detect_xml_type(root)
                    assert xml_type is not None
                    assert isinstance(xml_type, str)
                    assert len(xml_type) > 0
                    print(f"  ✓ {filename}: {xml_type}")
                except Exception as e:
                    error_msg = str(e)
                    failures.append((filename, error_msg))
                    print(f"  ✗ {filename}: {error_msg[:100]}")
            
            if failures:
                failure_details = "\n".join([
                    f"  • {filename}: {error[:150]}"
                    for filename, error in failures
                ])
                pytest.fail(
                    f"\n\n❌ {len(failures)} file(s) failed detect_xml_type:\n{failure_details}\n"
                )


# ============================================================================
# FUNCTION TEST 3: element_to_dict
# ============================================================================

class TestElementToDictFunction:
    """Test element_to_dict function with all actual volume files"""
    
    def test_element_to_dict_all_files(self, all_xml_files, load_xml_file):
        """Test that element_to_dict can convert all parseable files to dict"""
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', MagicMock()):
            from src.xml_parse_work import parse_xml, element_to_dict
            
            failures = []
            
            for filename, filepath in all_xml_files:
                raw_bytes = load_xml_file(filepath)
                try:
                    root = parse_xml(raw_bytes)
                    nested_dict = element_to_dict(root)
                    assert nested_dict is not None
                    print(f"  ✓ {filename}")
                except Exception as e:
                    error_msg = str(e)
                    failures.append((filename, error_msg))
                    print(f"  ✗ {filename}: {error_msg[:100]}")
            
            if failures:
                failure_details = "\n".join([
                    f"  • {filename}: {error[:150]}"
                    for filename, error in failures
                ])
                pytest.fail(
                    f"\n\n❌ {len(failures)} file(s) failed element_to_dict:\n{failure_details}\n"
                )


# ============================================================================
# FUNCTION TEST 4: flatten_dict
# ============================================================================

class TestFlattenDictFunction:
    """Test flatten_dict function with all actual volume files"""
    
    def test_flatten_dict_all_files(self, all_xml_files, load_xml_file):
        """Test that flatten_dict can flatten all parseable files"""
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', MagicMock()):
            from src.xml_parse_work import parse_xml, element_to_dict, flatten_dict
            
            failures = []
            
            for filename, filepath in all_xml_files:
                raw_bytes = load_xml_file(filepath)
                try:
                    root = parse_xml(raw_bytes)
                    nested_dict = element_to_dict(root)
                    flat_dict = flatten_dict(nested_dict)
                    assert flat_dict is not None
                    assert isinstance(flat_dict, dict)
                    print(f"  ✓ {filename}: {len(flat_dict)} columns")
                except Exception as e:
                    error_msg = str(e)
                    failures.append((filename, error_msg))
                    print(f"  ✗ {filename}: {error_msg[:100]}")
            
            if failures:
                failure_details = "\n".join([
                    f"  • {filename}: {error[:150]}"
                    for filename, error in failures
                ])
                pytest.fail(
                    f"\n\n❌ {len(failures)} file(s) failed flatten_dict:\n{failure_details}\n"
                )


# ============================================================================
# FUNCTION TEST 5: clean_column_name
# ============================================================================

class TestCleanColumnNameFunction:
    """Test clean_column_name function with column names from all actual files"""
    
    def test_clean_column_name_all_files(self, all_xml_files, load_xml_file):
        """Test that clean_column_name produces valid column names for all files"""
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', MagicMock()):
            from src.xml_parse_work import parse_xml, element_to_dict, flatten_dict
            
            failures = []
            
            for filename, filepath in all_xml_files:
                raw_bytes = load_xml_file(filepath)
                try:
                    root = parse_xml(raw_bytes)
                    nested_dict = element_to_dict(root)
                    flat_dict = flatten_dict(nested_dict)
                    
                    # Validate all column names are clean
                    invalid_cols = []
                    for col_name in flat_dict.keys():
                        if col_name.startswith('_') or col_name.endswith('_'):
                            invalid_cols.append(f"{col_name} (leading/trailing underscore)")
                        if '#' in col_name or '@' in col_name:
                            invalid_cols.append(f"{col_name} (contains # or @)")
                        if not col_name.replace('_', '').isalnum():
                            invalid_cols.append(f"{col_name} (non-alphanumeric chars)")
                    
                    if invalid_cols:
                        raise ValueError(f"Invalid column names: {', '.join(invalid_cols[:3])}")
                    
                    print(f"  ✓ {filename}: {len(flat_dict)} clean columns")
                    
                except Exception as e:
                    error_msg = str(e)
                    failures.append((filename, error_msg))
                    print(f"  ✗ {filename}: {error_msg[:100]}")
            
            if failures:
                failure_details = "\n".join([
                    f"  • {filename}: {error[:150]}"
                    for filename, error in failures
                ])
                pytest.fail(
                    f"\n\n❌ {len(failures)} file(s) failed clean_column_name validation:\n{failure_details}\n"
                )


# ============================================================================
# FULL PIPELINE TEST
# ============================================================================

class TestFullPipeline:
    """Test complete pipeline with all actual volume files"""
    
    def test_full_pipeline_all_files(self, all_xml_files, load_xml_file):
        """Test complete pipeline (parse → detect → convert → flatten) on all files"""
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', MagicMock()):
            from src.xml_parse_work import parse_xml, detect_xml_type, element_to_dict, flatten_dict
            
            failures = []
            
            for filename, filepath in all_xml_files:
                raw_bytes = load_xml_file(filepath)
                try:
                    # Step 1: Parse
                    root = parse_xml(raw_bytes)
                    
                    # Step 2: Detect type
                    xml_type = detect_xml_type(root)
                    
                    # Step 3: Convert to dict
                    nested = element_to_dict(root)
                    
                    # Step 4: Flatten
                    flattened = flatten_dict(nested)
                    
                    # Validate results
                    assert root is not None
                    assert xml_type is not None and len(xml_type) > 0
                    assert nested is not None
                    assert flattened is not None and isinstance(flattened, dict)
                    
                    print(f"  ✓ {filename}: {xml_type} ({len(flattened)} columns)")
                    
                except Exception as e:
                    error_msg = str(e)
                    failures.append((filename, error_msg))
                    print(f"  ✗ {filename}: {error_msg[:100]}")
            
            if failures:
                failure_details = "\n".join([
                    f"  • {filename}: {error[:150]}"
                    for filename, error in failures
                ])
                pytest.fail(
                    f"\n\n❌ {len(failures)} file(s) failed the full pipeline:\n{failure_details}\n"
                )
