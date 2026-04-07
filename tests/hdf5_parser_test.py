"""
Unit tests for HDF5 parsing module (src/hdf5_parse.py)

Test coverage:
- Unity Catalog setup (setup_unity_catalog)
- Audit table initialization (initialize_audit_table)
- HDF5 file parsing (parse_hdf5_to_dataframes)
- Patient ID extraction (extract_patient_ids_from_file)
- Audit record writing (record_file_processing_audit)

ALL tests run on ACTUAL files from the configured volume path.
Configure path via HDF5_INPUT_PATH environment variable.
"""

import os
import pytest
import h5py
from datetime import datetime
from unittest.mock import MagicMock, patch
from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType, ArrayType


HDF5_VOLUME_PATH = os.environ.get("HDF5_INPUT_PATH")

if not HDF5_VOLUME_PATH:
    raise ValueError("HDF5_INPUT_PATH environment variable must be set. Run tests via the Test Report Generator notebook.")


def pytest_generate_tests(metafunc):
    """Dynamically generate test parameters for all HDF5 files"""
    if "file_info" in metafunc.fixturenames:
        import json
        hdf5_files_json = os.environ.get('HDF5_FILES_JSON', '[]')
        
        try:
            hdf5_files = json.loads(hdf5_files_json)
            if not hdf5_files:
                pytest.skip(f"No HDF5 files found in {HDF5_VOLUME_PATH}")
            
            # Parameterize with file list
            metafunc.parametrize("file_info", hdf5_files, ids=lambda x: x[0])
        except Exception as e:
            pytest.skip(f"Cannot parse HDF5 file list from environment: {e}")


def convert_to_h5py_path(filepath):
    """Convert Unity Catalog volume path to h5py-compatible path.
    
    On serverless compute, /Volumes/ paths work directly with h5py.
    Just remove dbfs: prefix if present.
    """
    # Remove dbfs: prefix if present
    if filepath.startswith('dbfs:'):
        filepath = filepath.replace('dbfs:', '')
    
    return filepath


def has_valid_patient_ids(filepath, patient_id_field='patient_id'):
    """Check if file has valid (non-empty, non-null) patient IDs.
    
    Returns True only if:
    1. File has demographics group with patient_id field
    2. At least one patient ID is non-empty and non-null-like
    3. All patient IDs are unique (no duplicates)
    
    This EXACTLY matches the validation logic in hdf5_parse.py parse_hdf5_to_dataframes()
    """
    try:
        with h5py.File(filepath, 'r') as f:
            if 'demographics' not in f or patient_id_field not in f['demographics']:
                return False
            
            # Extract patient IDs
            patient_id_data = f['demographics'][patient_id_field][:]
            
            # Convert to strings
            if patient_id_data.dtype.kind in ['S', 'O']:
                patient_ids = [str(pid.decode('utf-8') if isinstance(pid, bytes) else pid) 
                               for pid in patient_id_data]
            else:
                patient_ids = [str(pid) for pid in patient_id_data]
            
            # Check 1: Valid patient IDs (EXACT logic from hdf5_parse.py)
            null_keywords = ['none', 'null', 'nan', '']
            invalid_count = 0
            
            for pid in patient_ids:
                if pid is None:
                    invalid_count += 1
                elif isinstance(pid, str):
                    pid_normalized = pid.strip().lower()
                    if not pid_normalized or pid_normalized in null_keywords:
                        invalid_count += 1
            
            # If all patient IDs are invalid, file is invalid
            if invalid_count == len(patient_ids):
                return False
            
            # If some (but not all) are invalid, file is still invalid
            if invalid_count > 0:
                return False
            
            # Check 2: No duplicates
            if len(patient_ids) != len(set(patient_ids)):
                return False
            
            return True
            
    except Exception:
        return False


@pytest.fixture
def mock_spark():
    """Mock Spark session with necessary methods"""
    spark = MagicMock()
    
    # Mock createDataFrame
    mock_df = MagicMock()
    mock_df.columns = ['patient_id', 'file_name', 'status']
    mock_df.count.return_value = 1
    spark.createDataFrame.return_value = mock_df
    
    # Mock catalog operations
    spark.catalog.tableExists.return_value = False
    
    # Mock SQL operations
    spark.sql.return_value = None
    
    return spark


@pytest.fixture
def audit_schema():
    """Fixture for audit table schema - matches AUDIT_SCHEMA from src/hdf5_parse.py"""
    return StructType([
        StructField('file_name', StringType(), False),
        StructField('file_path', StringType(), False),
        StructField('file_size_bytes', LongType(), True),
        StructField('status', StringType(), False),
        StructField('tables_created', ArrayType(StringType()), True),
        StructField('error_message', StringType(), True),
        StructField('process_start_time', TimestampType(), False),
        StructField('process_end_time', TimestampType(), True),
        StructField('processing_duration_seconds', LongType(), True)
    ])


class TestSetupUnityCatalog:
    """Test suite for setup_unity_catalog function"""
    
    def test_setup_unity_catalog_creates_catalog(self, mock_spark):
        """Verify catalog creation SQL is called"""
        with patch('src.hdf5_parse.spark', mock_spark), \
             patch('builtins.print'):
            from src.hdf5_parse import setup_unity_catalog
            
            setup_unity_catalog('test_catalog', 'test_schema')
            
            mock_spark.sql.assert_any_call("CREATE CATALOG IF NOT EXISTS test_catalog")
    
    def test_setup_unity_catalog_creates_schema(self, mock_spark):
        """Verify schema creation SQL is called"""
        with patch('src.hdf5_parse.spark', mock_spark), \
             patch('builtins.print'):
            from src.hdf5_parse import setup_unity_catalog
            
            setup_unity_catalog('test_catalog', 'test_schema')
            
            mock_spark.sql.assert_any_call("CREATE SCHEMA IF NOT EXISTS test_catalog.test_schema")


class TestInitializeAuditTable:
    """Test suite for initialize_audit_table function"""
    
    def test_initialize_audit_table_creates_when_not_exists(self, mock_spark):
        """Verify audit table is created when it doesn't exist"""
        mock_spark.catalog.tableExists.return_value = False
        
        with patch('src.hdf5_parse.spark', mock_spark), \
             patch('builtins.print'):
            from src.hdf5_parse import initialize_audit_table
            
            initialize_audit_table('test_catalog', 'test_schema', 'test_audit')
            
            mock_spark.createDataFrame.assert_called_once()
            mock_spark.catalog.tableExists.assert_called_with('test_catalog.test_schema.test_audit')
    
    def test_initialize_audit_table_skips_when_exists(self, mock_spark):
        """Verify audit table creation is skipped when table exists"""
        mock_spark.catalog.tableExists.return_value = True
        
        with patch('src.hdf5_parse.spark', mock_spark), \
             patch('builtins.print'):
            from src.hdf5_parse import initialize_audit_table
            
            initialize_audit_table('test_catalog', 'test_schema', 'test_audit')
            
            mock_spark.createDataFrame.assert_not_called()


class TestExtractPatientIds:
    """Test suite for extract_patient_ids_from_file function - tests on REAL files"""
    
    def test_extract_patient_ids_returns_dict(self, file_info):
        """Verify function returns a dictionary with patient IDs"""
        filename, filepath = file_info
        filepath = convert_to_h5py_path(filepath)
        
        from src.hdf5_parse import extract_patient_ids_from_file
        
        result = extract_patient_ids_from_file(filepath)
        
        assert isinstance(result, dict), f"{filename}: Expected dict, got {type(result)}"
        assert 'patient_id' in result, f"{filename}: Missing 'patient_id' key"
        assert 'count' in result, f"{filename}: Missing 'count' key"
        assert 'has_demographics' in result, f"{filename}: Missing 'has_demographics' key"
        
        # VALIDATION: File must have patient IDs to be processable
        assert result['count'] > 0, (
            f"{filename}: No patient IDs found (count=0). "
            f"File must contain extractable patient IDs to be valid for processing."
        )
        assert len(result['patient_id']) > 0, (
            f"{filename}: Patient ID list is empty. "
            f"File must have at least one patient ID."
        )
        
        print(f"  ✓ {filename}: {result['count']} patients")
    
    def test_extract_patient_ids_has_demographics_flag(self, file_info):
        """Verify has_demographics flag is correct"""
        filename, filepath = file_info
        filepath = convert_to_h5py_path(filepath)
        
        from src.hdf5_parse import extract_patient_ids_from_file
        
        # Check actual file structure
        with h5py.File(filepath, 'r') as f:
            has_demo = 'demographics' in f
        
        result = extract_patient_ids_from_file(filepath)
        
        assert result['has_demographics'] == has_demo, (
            f"{filename}: has_demographics flag mismatch"
        )
        print(f"  ✓ {filename}: demographics={'Yes' if has_demo else 'No'}")
    
    def test_extract_patient_ids_count_matches_list_length(self, file_info):
        """Verify patient ID count matches list length"""
        filename, filepath = file_info
        filepath = convert_to_h5py_path(filepath)
        
        from src.hdf5_parse import extract_patient_ids_from_file
        
        result = extract_patient_ids_from_file(filepath)
        
        # VALIDATION: Count must be > 0 and match list length
        assert result['count'] > 0, (
            f"{filename}: Patient count is 0. File is not valid for processing."
        )
        assert len(result['patient_id']) > 0, (
            f"{filename}: No patient IDs extracted. File must contain patient data."
        )
        assert len(result['patient_id']) == result['count'], (
            f"{filename}: Count mismatch - list has {len(result['patient_id'])} items but count is {result['count']}"
        )
        print(f"  ✓ {filename}: count validation passed")


class TestParseHDF5ToDataframes:
    """Test suite for parse_hdf5_to_dataframes function - tests on REAL files
    
    IMPORTANT: parse_hdf5_to_dataframes now raises ValueError for files:
    1. Without demographics group containing patient_id field
    2. With demographics but all/some patient IDs are empty/null-like values
    3. With duplicate patient_id values
    
    Tests handle all validation scenarios.
    """
    
    def test_parse_hdf5_returns_tuple_or_raises(self, file_info):
        """Verify function returns tuple for valid files or raises ValueError for invalid files"""
        filename, filepath = file_info
        filepath = convert_to_h5py_path(filepath)
        
        # Check if file has valid patient IDs (not just demographics, but valid data)
        file_is_valid = has_valid_patient_ids(filepath, 'patient_id')
        
        with patch('src.hdf5_parse.spark', MagicMock()) as mock_spark:
            # Setup mock to return proper DataFrame
            mock_df = MagicMock()
            mock_df.count.return_value = 1
            mock_df.columns = ['patient_id']
            
            # Mock the collect() chain for patient_id validation
            mock_row = MagicMock()
            mock_row.__getitem__ = MagicMock(return_value='PAT-001')
            mock_df.select.return_value.collect.return_value = [mock_row]
            
            mock_spark.createDataFrame.return_value = mock_df
            mock_spark.catalog.tableExists.return_value = False
            
            from src.hdf5_parse import parse_hdf5_to_dataframes
            
            if file_is_valid:
                # File should parse successfully
                result = parse_hdf5_to_dataframes(filepath, 'patient_id')
                assert isinstance(result, tuple), f"{filename}: Expected tuple, got {type(result)}"
                assert len(result) == 2, f"{filename}: Expected 2-tuple, got {len(result)}"
                print(f"  ✓ {filename}: returns tuple (valid file)")
            else:
                # File should raise ValueError with "Validation failed" or "Data quality validation failed"
                with pytest.raises(ValueError, match="validation failed"):
                    parse_hdf5_to_dataframes(filepath, 'patient_id')
                print(f"  ✓ {filename}: correctly raises ValueError (invalid file)")
    
    def test_parse_hdf5_returns_dataframe_or_none_for_demographics(self, file_info):
        """Verify demographics is DataFrame for valid files, or raises ValueError for invalid"""
        filename, filepath = file_info
        filepath = convert_to_h5py_path(filepath)
        
        # Check if file has valid patient IDs
        file_is_valid = has_valid_patient_ids(filepath, 'patient_id')
        
        with patch('src.hdf5_parse.spark', MagicMock()) as mock_spark:
            mock_df = MagicMock()
            mock_df.count.return_value = 1
            mock_df.columns = ['patient_id']
            
            # Mock the collect() chain
            mock_row = MagicMock()
            mock_row.__getitem__ = MagicMock(return_value='PAT-001')
            mock_df.select.return_value.collect.return_value = [mock_row]
            
            mock_spark.createDataFrame.return_value = mock_df
            mock_spark.catalog.tableExists.return_value = False
            
            from src.hdf5_parse import parse_hdf5_to_dataframes
            
            if file_is_valid:
                demographics_df, _ = parse_hdf5_to_dataframes(filepath, 'patient_id')
                assert demographics_df is not None and hasattr(demographics_df, 'columns'), (
                    f"{filename}: Demographics should be DataFrame-like for valid files"
                )
                print(f"  ✓ {filename}: demographics validation passed (valid file)")
            else:
                with pytest.raises(ValueError, match="validation failed"):
                    parse_hdf5_to_dataframes(filepath, 'patient_id')
                print(f"  ✓ {filename}: correctly raises ValueError (invalid file)")
    
    def test_parse_hdf5_returns_list_for_child_tables(self, file_info):
        """Verify child_tables is a list of tuples for valid files"""
        filename, filepath = file_info
        filepath = convert_to_h5py_path(filepath)
        
        # Check if file has valid patient IDs
        file_is_valid = has_valid_patient_ids(filepath, 'patient_id')
        
        with patch('src.hdf5_parse.spark', MagicMock()) as mock_spark:
            mock_df = MagicMock()
            mock_df.count.return_value = 1
            mock_df.columns = ['patient_id']
            
            # Mock the collect() chain
            mock_row = MagicMock()
            mock_row.__getitem__ = MagicMock(return_value='PAT-001')
            mock_df.select.return_value.collect.return_value = [mock_row]
            
            mock_spark.createDataFrame.return_value = mock_df
            mock_spark.catalog.tableExists.return_value = False
            
            from src.hdf5_parse import parse_hdf5_to_dataframes
            
            if file_is_valid:
                _, child_tables = parse_hdf5_to_dataframes(filepath, 'patient_id')
                
                assert isinstance(child_tables, list), f"{filename}: Expected list, got {type(child_tables)}"
                
                for item in child_tables:
                    assert isinstance(item, tuple) and len(item) == 2, (
                        f"{filename}: Each child table should be (name, df) tuple"
                    )
                print(f"  ✓ {filename}: child tables validation passed (valid file)")
            else:
                with pytest.raises(ValueError, match="validation failed"):
                    parse_hdf5_to_dataframes(filepath, 'patient_id')
                print(f"  ✓ {filename}: correctly raises ValueError (invalid file)")


class TestValidatePatientIds:
    """Test suite specifically for validating patient ID content quality.
    
    Tests that the parser correctly rejects files with:
    - All empty patient IDs ('')
    - All null-like patient IDs ('None', 'null', etc.)
    - Duplicate patient IDs
    """
    
    def test_file_with_all_empty_patient_ids_should_fail(self, file_info):
        """Files with all empty string patient IDs should raise ValueError"""
        filename, filepath = file_info
        filepath = convert_to_h5py_path(filepath)
        
        # Check if this file has all empty patient IDs
        has_all_empty = False
        patient_ids = []
        try:
            with h5py.File(filepath, 'r') as f:
                if 'demographics' in f and 'patient_id' in f['demographics']:
                    patient_ids = f['demographics']['patient_id'][:]
                    # Convert to strings
                    if patient_ids.dtype.kind in ['S', 'O']:
                        patient_ids = [str(pid.decode('utf-8') if isinstance(pid, bytes) else pid) 
                                      for pid in patient_ids]
                    else:
                        patient_ids = [str(pid) for pid in patient_ids]
                    
                    # Check if ALL are empty
                    if len(patient_ids) > 0 and all(pid.strip() == '' for pid in patient_ids):
                        has_all_empty = True
        except Exception:
            pass
        
        if has_all_empty:
            # This file should fail validation
            with patch('src.hdf5_parse.spark', MagicMock()) as mock_spark:
                mock_df = MagicMock()
                mock_df.count.return_value = len(patient_ids)
                mock_df.columns = ['patient_id']
                
                # Mock the collect() chain to return empty strings
                mock_rows = [MagicMock() for _ in patient_ids]
                for i, row in enumerate(mock_rows):
                    row.__getitem__ = MagicMock(return_value=patient_ids[i])
                mock_df.select.return_value.collect.return_value = mock_rows
                
                mock_spark.createDataFrame.return_value = mock_df
                mock_spark.catalog.tableExists.return_value = False
                
                from src.hdf5_parse import parse_hdf5_to_dataframes
                
                with pytest.raises(ValueError, match="Data quality validation failed"):
                    parse_hdf5_to_dataframes(filepath, 'patient_id')
                
                print(f"  ✓ {filename}: correctly rejects file with all empty patient IDs")
        else:
            # Not an all-empty file, skip this specific test
            pytest.skip(f"{filename}: Not a file with all empty patient IDs")
    
    def test_file_with_all_null_like_patient_ids_should_fail(self, file_info):
        """Files with all null-like patient IDs ('None', 'null', etc.) should raise ValueError"""
        filename, filepath = file_info
        filepath = convert_to_h5py_path(filepath)
        
        # Check if this file has all null-like patient IDs
        has_all_null_like = False
        patient_ids = []
        null_keywords = ['none', 'null', 'nan', '']
        
        try:
            with h5py.File(filepath, 'r') as f:
                if 'demographics' in f and 'patient_id' in f['demographics']:
                    patient_ids = f['demographics']['patient_id'][:]
                    # Convert to strings
                    if patient_ids.dtype.kind in ['S', 'O']:
                        patient_ids = [str(pid.decode('utf-8') if isinstance(pid, bytes) else pid) 
                                      for pid in patient_ids]
                    else:
                        patient_ids = [str(pid) for pid in patient_ids]
                    
                    # Check if ALL are null-like (using EXACT validation logic)
                    if len(patient_ids) > 0 and all(
                        pid.strip().lower() in null_keywords for pid in patient_ids
                    ):
                        has_all_null_like = True
        except Exception:
            pass
        
        if has_all_null_like:
            # This file should fail validation
            with patch('src.hdf5_parse.spark', MagicMock()) as mock_spark:
                mock_df = MagicMock()
                mock_df.count.return_value = len(patient_ids)
                mock_df.columns = ['patient_id']
                
                # Mock the collect() chain to return null-like values
                mock_rows = [MagicMock() for _ in patient_ids]
                for i, row in enumerate(mock_rows):
                    row.__getitem__ = MagicMock(return_value=patient_ids[i])
                mock_df.select.return_value.collect.return_value = mock_rows
                
                mock_spark.createDataFrame.return_value = mock_df
                mock_spark.catalog.tableExists.return_value = False
                
                from src.hdf5_parse import parse_hdf5_to_dataframes
                
                with pytest.raises(ValueError, match="Data quality validation failed"):
                    parse_hdf5_to_dataframes(filepath, 'patient_id')
                
                print(f"  ✓ {filename}: correctly rejects file with all null-like patient IDs ('{patient_ids[0]}')")
        else:
            # Not an all-null-like file, skip this specific test
            pytest.skip(f"{filename}: Not a file with all null-like patient IDs")
    
    def test_file_with_duplicate_patient_ids_should_fail(self, file_info):
        """Files with duplicate patient IDs should raise ValueError"""
        filename, filepath = file_info
        filepath = convert_to_h5py_path(filepath)
        
        # Check if this file has duplicate patient IDs
        has_duplicates = False
        patient_ids = []
        
        try:
            with h5py.File(filepath, 'r') as f:
                if 'demographics' in f and 'patient_id' in f['demographics']:
                    patient_ids = f['demographics']['patient_id'][:]
                    # Convert to strings
                    if patient_ids.dtype.kind in ['S', 'O']:
                        patient_ids = [str(pid.decode('utf-8') if isinstance(pid, bytes) else pid) 
                                      for pid in patient_ids]
                    else:
                        patient_ids = [str(pid) for pid in patient_ids]
                    
                    # Check for duplicates
                    if len(patient_ids) > 0 and len(patient_ids) != len(set(patient_ids)):
                        has_duplicates = True
        except Exception:
            pass
        
        if has_duplicates:
            # This file should fail validation
            with patch('src.hdf5_parse.spark', MagicMock()) as mock_spark:
                mock_df = MagicMock()
                mock_df.count.return_value = len(patient_ids)
                mock_df.columns = ['patient_id']
                
                # Mock the collect() chain to return duplicate values
                mock_rows = [MagicMock() for _ in patient_ids]
                for i, row in enumerate(mock_rows):
                    row.__getitem__ = MagicMock(return_value=patient_ids[i])
                mock_df.select.return_value.collect.return_value = mock_rows
                
                mock_spark.createDataFrame.return_value = mock_df
                mock_spark.catalog.tableExists.return_value = False
                
                from src.hdf5_parse import parse_hdf5_to_dataframes
                
                with pytest.raises(ValueError, match="Data quality validation failed"):
                    parse_hdf5_to_dataframes(filepath, 'patient_id')
                
                print(f"  ✓ {filename}: correctly rejects file with duplicate patient IDs")
        else:
            # Not a file with duplicates, skip this specific test
            pytest.skip(f"{filename}: Not a file with duplicate patient IDs")
    
    def test_helper_has_valid_patient_ids_matches_parser_behavior(self, file_info):
        """Verify that has_valid_patient_ids helper matches parse_hdf5_to_dataframes validation"""
        filename, filepath = file_info
        filepath = convert_to_h5py_path(filepath)
        
        # Get helper function result
        helper_says_valid = has_valid_patient_ids(filepath, 'patient_id')
        
        # Try parsing with the actual parser
        parser_succeeded = False
        with patch('src.hdf5_parse.spark', MagicMock()) as mock_spark:
            mock_df = MagicMock()
            mock_df.count.return_value = 1
            mock_df.columns = ['patient_id']
            
            # Mock the collect() chain
            mock_row = MagicMock()
            mock_row.__getitem__ = MagicMock(return_value='PAT-001')
            mock_df.select.return_value.collect.return_value = [mock_row]
            
            mock_spark.createDataFrame.return_value = mock_df
            mock_spark.catalog.tableExists.return_value = False
            
            from src.hdf5_parse import parse_hdf5_to_dataframes
            
            try:
                parse_hdf5_to_dataframes(filepath, 'patient_id')
                parser_succeeded = True
            except ValueError:
                parser_succeeded = False
            except Exception:
                # Other errors (file access, etc.) - skip this test
                pytest.skip(f"{filename}: File has access/format errors")
        
        # Helper and parser should agree
        assert helper_says_valid == parser_succeeded, (
            f"{filename}: Helper says valid={helper_says_valid}, "
            f"but parser {'succeeded' if parser_succeeded else 'failed'}. "
            f"Validation logic mismatch!"
        )
        
        print(f"  ✓ {filename}: helper and parser agree (valid={helper_says_valid})")


class TestRecordFileProcessingAudit:
    """Test suite for record_file_processing_audit function"""
    
    def test_record_audit_calculates_duration(self, mock_spark):
        """Verify processing duration is calculated correctly"""
        start_time = datetime(2024, 1, 1, 10, 0, 0)
        
        file_info = {
            'file_name': 'test.h5',
            'file_path': '/path/to/test.h5',
            'file_size': 1024,
            'start_time': start_time
        }
        
        with patch('src.hdf5_parse.spark', mock_spark), \
             patch('builtins.print'), \
             patch('src.hdf5_parse.datetime') as mock_datetime:
            # Mock end time to be 45 seconds after start
            mock_datetime.now.return_value = datetime(2024, 1, 1, 10, 0, 45)
            
            from src.hdf5_parse import record_file_processing_audit
            
            record_file_processing_audit(
                file_info=file_info,
                status='SUCCESS',
                tables_created=['demographics'],
                error_message=None,
                catalog='test_catalog',
                schema='test_schema',
                audit_table_name='test_audit'
            )
            
            # Verify createDataFrame was called
            mock_spark.createDataFrame.assert_called_once()
            call_args = mock_spark.createDataFrame.call_args[0][0][0]
            
            # Check duration
            assert call_args['processing_duration_seconds'] == 45
    
    def test_record_audit_captures_success_status(self, mock_spark):
        """Verify success status is captured"""
        file_info = {
            'file_name': 'test.h5',
            'file_path': '/path/to/test.h5',
            'file_size': 1024,
            'start_time': datetime.now()
        }
        
        with patch('src.hdf5_parse.spark', mock_spark), \
             patch('builtins.print'):
            from src.hdf5_parse import record_file_processing_audit
            
            record_file_processing_audit(
                file_info=file_info,
                status='SUCCESS',
                tables_created=['demographics', 'lab_results'],
                error_message=None,
                catalog='test_catalog',
                schema='test_schema',
                audit_table_name='test_audit'
            )
            
            call_args = mock_spark.createDataFrame.call_args[0][0][0]
            assert call_args['status'] == 'SUCCESS'
            assert call_args['tables_created'] == ['demographics', 'lab_results']
    
    def test_record_audit_captures_failure_status(self, mock_spark):
        """Verify failure status and error message are captured"""
        file_info = {
            'file_name': 'test.h5',
            'file_path': '/path/to/test.h5',
            'file_size': 1024,
            'start_time': datetime.now()
        }
        
        with patch('src.hdf5_parse.spark', mock_spark), \
             patch('builtins.print'):
            from src.hdf5_parse import record_file_processing_audit
            
            record_file_processing_audit(
                file_info=file_info,
                status='FAILED',
                tables_created=[],
                error_message='Test error message',
                catalog='test_catalog',
                schema='test_schema',
                audit_table_name='test_audit'
            )
            
            call_args = mock_spark.createDataFrame.call_args[0][0][0]
            assert call_args['status'] == 'FAILED'
            assert call_args['error_message'] == 'Test error message'
            assert call_args['tables_created'] == []
