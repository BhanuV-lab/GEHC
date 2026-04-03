"""
Unit tests for XML parsing module (src/xml_parse_work.py)

Test coverage:
- XML sanitization (BOM, encoding, junk prefix, declarations, quotes, ampersands)
- XML parsing with retry logic
- XML type detection and classification
- Element-to-dictionary conversion
- Column name cleaning and validation
- Dictionary flattening with nested structures
- DataFrame creation with metadata handling
- Database write operations (mocked)
- Audit record writing
- End-to-end file processing

Tests dynamically discover and test all XML files from the configured volume path.
Configure path via XML_INPUT_PATH environment variable.
"""

import os
import pytest
import xml.etree.ElementTree as ET
from datetime import datetime
from unittest.mock import MagicMock, patch
from pyspark.sql.types import StructType, StructField, StringType, LongType, IntegerType, TimestampType, DoubleType


VOLUME_PATH = os.environ.get("XML_INPUT_PATH")

if not VOLUME_PATH:
    raise ValueError("XML_INPUT_PATH environment variable must be set. Run tests via the Test Report Generator notebook.")



@pytest.fixture(scope="session")
def all_xml_files():
    """Get XML files from environment variable (discovered by notebook)"""
    import json
    
    # Read file list from environment variable
    xml_files_json = os.environ.get('XML_FILES_JSON', '[]')
    
    # Debug: show what we got
    print(f"\n🔍 DEBUG: XML_FILES_JSON env var length: {len(xml_files_json)} chars")
    print(f"🔍 DEBUG: First 200 chars: {xml_files_json[:200]}")
    
    try:
        xml_files = json.loads(xml_files_json)
        print(f"🔍 DEBUG: Parsed {len(xml_files)} files from JSON")
        
        if not xml_files:
            pytest.skip(f"No XML files found - JSON was empty")
        
        print(f"✓ Loaded {len(xml_files)} XML files from environment")
        for name, _ in xml_files:
            print(f"  • {name}")
        
        return xml_files
    except Exception as e:
        print(f"🔍 DEBUG: Exception during parsing: {type(e).__name__}: {e}")
        pytest.skip(f"Cannot parse XML file list from environment: {e}")


@pytest.fixture
def load_xml_file():
    """Fixture to load any XML file from volume as bytes"""
    def _loader(filepath):
        # Convert dbfs:// URI to local filesystem path
        if filepath.startswith('dbfs:'):
            filepath = filepath[5:]  # Remove 'dbfs:' prefix
        
        try:
            with open(filepath, 'rb') as f:
                return f.read()
        except FileNotFoundError:
            pytest.skip(f"File not found: {filepath}")
    return _loader


@pytest.fixture
def mock_spark():
    """Mock Spark session with necessary methods"""
    spark = MagicMock()
    spark.createDataFrame.return_value = MagicMock()
    spark.catalog.tableExists.return_value = False
    spark.table.return_value = MagicMock()
    spark.read.format.return_value.load.return_value.select.return_value.first.return_value = [b'<?xml version="1.0"?><root><patient_id>123</patient_id></root>']
    return spark


@pytest.fixture
def mock_dbutils():
    """Mock dbutils for Databricks operations"""
    dbutils = MagicMock()
    dbutils.fs.ls.return_value = []
    return dbutils


@pytest.fixture
def mock_delta_table():
    """Mock DeltaTable for merge operations"""
    delta_table = MagicMock()
    delta_table.alias.return_value.merge.return_value.whenMatchedUpdateAll.return_value.whenNotMatchedInsertAll.return_value.execute.return_value = None
    return delta_table


class TestSanitizeXml:
    """Test suite for sanitize_xml function using synthetic test data"""
    
    def test_sanitize_xml_with_utf8_bom(self):
        raw_bytes = b'\xef\xbb\xbf<?xml version="1.0"?><root>test</root>'
        
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', MagicMock()):
            from src.xml_parse_work import sanitize_xml
            xml_string, flags = sanitize_xml(raw_bytes)
            
            assert "UTF8_BOM_REMOVED" in flags
            assert xml_string.startswith('<?xml')
    
    def test_sanitize_xml_with_utf16_bom(self):
        raw_bytes = b'\xff\xfe<?xml version="1.0"?><root>test</root>'
        
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', MagicMock()):
            from src.xml_parse_work import sanitize_xml
            xml_string, flags = sanitize_xml(raw_bytes)
            
            assert "UTF16_BOM_REMOVED" in flags
    
    def test_sanitize_xml_with_junk_prefix(self):
        raw_bytes = b'JUNK123<?xml version="1.0"?><root>test</root>'
        
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', MagicMock()):
            from src.xml_parse_work import sanitize_xml
            xml_string, flags = sanitize_xml(raw_bytes)
            
            assert "JUNK_PREFIX_REMOVED" in flags
            assert xml_string.startswith('<?xml')
    
    def test_sanitize_xml_with_malformed_declaration(self):
        raw_bytes = b'<?xml?><root>test</root>'
        
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', MagicMock()):
            from src.xml_parse_work import sanitize_xml
            xml_string, flags = sanitize_xml(raw_bytes)
            
            assert "XML_DECLARATION_REPAIRED" in flags
            assert 'version="1.0"' in xml_string
    
    def test_sanitize_xml_with_smart_quotes(self):
        raw_bytes = '<?xml version=\u201c1.0\u201d encoding=\u201cUTF-8\u201d?><root>test</root>'.encode('utf-8')
        
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', MagicMock()):
            from src.xml_parse_work import sanitize_xml
            xml_string, flags = sanitize_xml(raw_bytes)
            
            assert '"' not in xml_string and '"' not in xml_string
            assert len(xml_string) > 0
    
    def test_sanitize_xml_with_unescaped_ampersands(self):
        raw_bytes = b'<?xml version="1.0"?><root><text>A & B & C</text></root>'
        
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', MagicMock()):
            from src.xml_parse_work import sanitize_xml
            xml_string, flags = sanitize_xml(raw_bytes)
            
            assert "AMPERSANDS_ESCAPED" in flags
            assert '&amp;' in xml_string
    
    def test_sanitize_xml_preserves_valid_entities(self):
        raw_bytes = b'<?xml version="1.0"?><root><text>&lt;tag&gt; &amp; &quot;test&quot;</text></root>'
        
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', MagicMock()):
            from src.xml_parse_work import sanitize_xml
            xml_string, flags = sanitize_xml(raw_bytes)
            
            assert '&lt;' in xml_string
            assert '&gt;' in xml_string
            assert '&amp;' in xml_string


class TestSanitizeXmlWithVolumeFiles:
    """Test sanitize_xml with actual files from volume"""
    
    def test_sanitize_all_volume_files(self, all_xml_files, load_xml_file):
        """Test that ALL XML files can be sanitized without errors"""
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', MagicMock()):
            from src.xml_parse_work import sanitize_xml
            
            results = []
            failed_files = []
            
            for filename, filepath in all_xml_files:
                raw_bytes = load_xml_file(filepath)
                try:
                    xml_string, flags = sanitize_xml(raw_bytes)
                    results.append({
                        'file': filename,
                        'status': 'SUCCESS',
                        'flags': flags,
                        'output_length': len(xml_string)
                    })
                except Exception as e:
                    results.append({
                        'file': filename,
                        'status': 'FAILED',
                        'error': str(e)
                    })
                    failed_files.append(f"{filename}: {str(e)}")
            
            print(f"\n\nSanitization Results for {len(results)} files:")
            for r in results:
                status_emoji = '✓' if r['status'] == 'SUCCESS' else '✗'
                print(f"  {status_emoji} {r['file']}: {r['status']}")
                if r['status'] == 'SUCCESS' and r.get('flags'):
                    print(f"      Flags: {', '.join(r['flags'])}")
                elif r['status'] == 'FAILED':
                    print(f"      Error: {r['error'][:100]}")
            
            success_count = sum(1 for r in results if r['status'] == 'SUCCESS')
            fail_count = len(failed_files)
            
            # UPDATED: Assert that ALL files succeed, not just one
            assert fail_count == 0, (
                f"❌ {fail_count} file(s) failed sanitization:\n" + 
                "\n".join([f"  • {f}" for f in failed_files])
            )


class TestParseXml:
    """Test suite for parse_xml function"""
    
    def test_parse_all_volume_files(self, all_xml_files, load_xml_file):
        """Test that ALL volume files can be parsed successfully"""
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', MagicMock()):
            from src.xml_parse_work import sanitize_xml, parse_xml
            
            results = []
            failed_files = []
            
            for filename, filepath in all_xml_files:
                raw_bytes = load_xml_file(filepath)
                try:
                    xml_string, flags = sanitize_xml(raw_bytes)
                    root = parse_xml(xml_string)
                    results.append({
                        'file': filename,
                        'status': 'SUCCESS',
                        'root_tag': root.tag,
                        'child_count': len(list(root))
                    })
                except ET.ParseError as e:
                    results.append({
                        'file': filename,
                        'status': 'PARSE_ERROR',
                        'error': str(e)
                    })
                    failed_files.append(f"{filename}: ParseError - {str(e)[:100]}")
                except Exception as e:
                    results.append({
                        'file': filename,
                        'status': 'ERROR',
                        'error': str(e)
                    })
                    failed_files.append(f"{filename}: {type(e).__name__} - {str(e)[:100]}")
            
            print(f"\n\nParsing Results for {len(results)} files:")
            for r in results:
                if r['status'] == 'SUCCESS':
                    print(f"  ✓ {r['file']}: {r['root_tag']} ({r['child_count']} children)")
                else:
                    print(f"  ✗ {r['file']}: {r['status']} - {r['error'][:100]}")
            
            success_count = sum(1 for r in results if r['status'] == 'SUCCESS')
            fail_count = len(failed_files)
            
            print(f"\n  Successfully parsed: {success_count}/{len(results)} files")
            
            # UPDATED: Assert that ALL files parse successfully
            assert fail_count == 0, (
                f"❌ {fail_count} file(s) failed to parse:\n" + 
                "\n".join([f"  • {f}" for f in failed_files])
            )


class TestElementToDict:
    """Test suite for element_to_dict function"""
    
    def test_element_to_dict_with_attributes(self):
        xml = '<?xml version="1.0"?><root><patient id="123" status="active">John</patient></root>'
        
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', MagicMock()):
            from src.xml_parse_work import parse_xml, element_to_dict
            root = parse_xml(xml)
            result = element_to_dict(root)
            
            assert isinstance(result, dict)
            assert 'patient' in result
    
    def test_element_to_dict_multiple_same_tag(self):
        xml = '<?xml version="1.0"?><root><item>A</item><item>B</item><item>C</item></root>'
        
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', MagicMock()):
            from src.xml_parse_work import parse_xml, element_to_dict
            root = parse_xml(xml)
            result = element_to_dict(root)
            
            assert 'item' in result
            assert isinstance(result['item'], list)
            assert len(result['item']) == 3


class TestCleanColumnName:
    """Test suite for clean_column_name function"""
    
    def test_clean_column_name_removes_special_chars(self):
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', MagicMock()):
            from src.xml_parse_work import clean_column_name
            result = clean_column_name('#text')
            
            assert result == 'text'
    
    def test_clean_column_name_lowercase_conversion(self):
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', MagicMock()):
            from src.xml_parse_work import clean_column_name
            result = clean_column_name('PatientID')
            
            assert result == 'patientid'
    
    def test_clean_column_name_replaces_non_alphanumeric(self):
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', MagicMock()):
            from src.xml_parse_work import clean_column_name
            result = clean_column_name('patient-name@2024')
            
            assert result == 'patient_name2024'
    
    def test_clean_column_name_starts_with_digit(self):
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', MagicMock()):
            from src.xml_parse_work import clean_column_name
            result = clean_column_name('123field')
            
            assert result == 'col_123field'


class TestFlattenDict:
    """Test suite for flatten_dict function"""
    
    def test_flatten_dict_with_list(self):
        nested = {
            'measurements': [
                {'type': 'HR', 'value': '72'},
                {'type': 'BP', 'value': '120/80'}
            ]
        }
        
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', MagicMock()):
            from src.xml_parse_work import flatten_dict
            result = flatten_dict(nested)
            
            assert 'measurements_0_type' in result
            assert 'measurements_1_type' in result
    
    def test_flatten_dict_deep_nesting(self):
        nested = {'l1': {'l2': {'l3': {'l4': {'l5': 'deep_value'}}}}}
        
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', MagicMock()):
            from src.xml_parse_work import flatten_dict
            result = flatten_dict(nested)
            
            assert len(result) > 0
            assert 'deep_value' in result.values()


class TestCreateDataframeWithMetadata:
    """Test suite for create_dataframe_with_metadata function"""
    
    def test_create_dataframe_empty_rows(self, mock_spark):
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', mock_spark):
            from src.xml_parse_work import create_dataframe_with_metadata
            result = create_dataframe_with_metadata([], 'patient', is_base_table=True)
            
            assert result is None
    
    def test_create_dataframe_removes_metadata_columns(self, mock_spark):
        rows = [
            {
                'patient_id': '123',
                'name': 'John',
                '_source_file': 'file.xml',
                '_file_name': 'file.xml',
                '_file_patient_id': '123'
            }
        ]
        
        mock_df = MagicMock()
        mock_df.columns = ['patient_id', 'name']
        mock_spark.createDataFrame.return_value = mock_df
        
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', mock_spark):
            from src.xml_parse_work import create_dataframe_with_metadata
            result = create_dataframe_with_metadata(rows, 'patient', is_base_table=True)
            
            call_args = mock_spark.createDataFrame.call_args[0][0]
            assert '_source_file' not in call_args[0]


class TestWriteOperations:
    """Test suite for database write operations"""
    
    def test_write_base_patient_table_validates_patient_id(self, mock_spark):
        mock_df = MagicMock()
        mock_df.columns = ['name', 'age']
        
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', mock_spark):
            from src.xml_parse_work import write_base_patient_table
            
            with pytest.raises(ValueError, match="Patient ID field"):
                write_base_patient_table(mock_df, 'test', 'test', 'patient_id')
    
    def test_write_child_table_skips_empty(self, mock_spark):
        mock_df = MagicMock()
        mock_df.columns = ['patient_id', 'data']
        mock_df.count.return_value = 0
        
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', mock_spark), \
             patch('builtins.print'):
            from src.xml_parse_work import write_child_table
            write_child_table(mock_df, 'empty_table', 'test', 'test', 'patient_id')
            
            assert not mock_df.write.format.called


class TestWriteAuditRecord:
    """Test suite for write_audit_record function"""
    
    def test_write_audit_record_calculates_duration(self, mock_spark):
        mock_audit_df = MagicMock()
        mock_spark.createDataFrame.return_value = mock_audit_df
        
        write_chain = MagicMock()
        mock_audit_df.write.format.return_value.mode.return_value.saveAsTable = write_chain
        
        start_time = datetime(2024, 1, 1, 10, 0, 0)
        end_time = datetime(2024, 1, 1, 10, 0, 30)
        
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', mock_spark), \
             patch('builtins.print'):
            from src.xml_parse_work import write_audit_record
            
            write_audit_record(
                file_path='/path/to/file.xml',
                file_name='file.xml',
                file_size_bytes=1024,
                xml_type='patient',
                root_tag='root',
                row_count=1,
                target_table='patient',
                patient_ids=['123'],
                process_start_time=start_time,
                process_end_time=end_time,
                sanitization_flags=[],
                parse_status='SUCCESS',
                error_message=None,
                catalog='test',
                schema='default',
                audit_table_name='audit'
            )
            
            call_args = mock_spark.createDataFrame.call_args[0][0][0]
            duration = call_args[10]
            assert duration == 30.0


class TestProcessXmlFile:
    """Test suite for process_xml_file function"""
    
    def test_process_xml_file_handles_parse_error(self, mock_spark):
        invalid_xml = b'This is not XML'
        mock_file_df = MagicMock()
        mock_file_df.select.return_value.first.return_value = [invalid_xml]
        mock_spark.read.format.return_value.load.return_value = mock_file_df
        
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', mock_spark), \
             patch('builtins.print'):
            from src.xml_parse_work import process_xml_file
            result = process_xml_file('/path/to/file.xml', 'patient_id', 'root')
            
            assert result['status'] == 'FAILED'
            assert result['error_message'] is not None


class TestIntegrationWithVolumeFiles:
    """End-to-end integration tests using actual volume files"""
    
    def test_full_pipeline_all_volume_files(self, all_xml_files, load_xml_file):
        """Test that ALL XML files complete the full pipeline successfully"""
        with patch('src.xml_parse_work.dbutils', MagicMock()), \
             patch('src.xml_parse_work.spark', MagicMock()):
            from src.xml_parse_work import sanitize_xml, parse_xml, element_to_dict, flatten_dict
            
            results = []
            failed_files = []
            
            for filename, filepath in all_xml_files:
                raw_bytes = load_xml_file(filepath)
                try:
                    xml_string, flags = sanitize_xml(raw_bytes)
                    root = parse_xml(xml_string)
                    nested = element_to_dict(root)
                    flattened = flatten_dict(nested)
                    
                    results.append({
                        'file': filename,
                        'status': 'SUCCESS',
                        'root_tag': root.tag,
                        'column_count': len(flattened),
                        'flags': flags
                    })
                except Exception as e:
                    results.append({
                        'file': filename,
                        'status': 'FAILED',
                        'error': str(e)[:100]
                    })
                    failed_files.append(f"{filename}: {type(e).__name__} - {str(e)[:100]}")
            
            print(f"\n\nFull Pipeline Results for {len(results)} files:")
            for r in results:
                if r['status'] == 'SUCCESS':
                    print(f"  ✓ {r['file']}: {r['root_tag']} → {r['column_count']} columns")
                else:
                    print(f"  ✗ {r['file']}: {r['error']}")
            
            success_count = sum(1 for r in results if r['status'] == 'SUCCESS')
            fail_count = len(failed_files)
            
            print(f"\n  Summary: {success_count} succeeded, {fail_count} failed")
            
            # UPDATED: Assert that ALL files succeed through the full pipeline
            assert fail_count == 0, (
                f"❌ {fail_count} file(s) failed the full pipeline:\n" + 
                "\n".join([f"  • {f}" for f in failed_files])
            )
