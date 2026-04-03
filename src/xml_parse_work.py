# Auto-generated from: /Workspace/Users/bhanulatha.vaddadhi@gmail.com/xml_parse_work
# All functions and classes extracted from the notebook.

import re
import xml.etree.ElementTree as ET
from datetime import datetime
#from pyspark.sql.functions import col
from delta.tables import DeltaTable
from pyspark.sql.types import StructType, StructField, StringType, LongType, IntegerType, TimestampType, DoubleType


# Get dbutils and spark from globals (available in notebook context)
def _get_globals():
    import __main__
    return __main__.__dict__

dbutils = None
spark = None

def _init_globals():
    global dbutils, spark
    g = _get_globals()
    dbutils = g.get('dbutils')
    spark = g.get('spark')
    if dbutils is None:
        raise RuntimeError("dbutils not available - this module must be run in a Databricks notebook context")
    if spark is None:
        raise RuntimeError("spark not available - this module must be run in a Databricks notebook context")

# Initialize on import
_init_globals()


# ============================================================================
# MODULE-LEVEL CONSTANTS AND SCHEMAS
# ============================================================================

# Default patient ID field name (can be overridden by calling notebook)
PATIENT_ID_FIELD = 'patient_id'

# Audit table schema definition
audit_schema = StructType([
    StructField("file_path", StringType(), False),
    StructField("file_name", StringType(), False),
    StructField("file_size_bytes", LongType(), False),
    StructField("xml_type", StringType(), True),
    StructField("root_tag", StringType(), True),
    StructField("row_count", IntegerType(), False),
    StructField("target_table", StringType(), True),
    StructField("patient_ids", StringType(), True),
    StructField("process_start_time", TimestampType(), False),
    StructField("process_end_time", TimestampType(), False),
    StructField("process_duration_s", DoubleType(), False),
    StructField("sanitization_flags", StringType(), True),
    StructField("parse_status", StringType(), False),
    StructField("error_message", StringType(), True)
])

# Runtime configuration variables (set by calling notebook before main())
XML_FILES_DF = None
ROOT_ROW_TAG = None
OUTPUT_CATALOG = None
OUTPUT_SCHEMA = None
AUDIT_TABLE_NAME = None


# ============================================================================
# XML PROCESSING FUNCTIONS
# ============================================================================

def sanitize_xml(raw_bytes: bytes) -> tuple:
    """
    Sanitize raw XML bytes to handle common real-world issues.
    
    Args:
        raw_bytes: Raw byte content from XML file
    
    Returns:
        Tuple of (sanitized_xml_string, list_of_sanitization_flags)
    """
    sanitization_flags = []
    
    try:
        # Step 1: Strip BOM (Byte Order Mark)
        if raw_bytes.startswith(b'\xef\xbb\xbf'):  # UTF-8 BOM
            raw_bytes = raw_bytes[3:]
            sanitization_flags.append("UTF8_BOM_REMOVED")
        elif raw_bytes.startswith(b'\xff\xfe') or raw_bytes.startswith(b'\xfe\xff'):  # UTF-16 BOM
            raw_bytes = raw_bytes[2:]
            sanitization_flags.append("UTF16_BOM_REMOVED")
        
        # Decode to string (try UTF-8, fallback to latin-1)
        try:
            xml_string = raw_bytes.decode('utf-8')
        except UnicodeDecodeError:
            xml_string = raw_bytes.decode('latin-1')
            sanitization_flags.append("LATIN1_ENCODING_USED")
        
        # Step 2: Strip junk characters before first '<'
        first_bracket = xml_string.find('<')
        if first_bracket > 0:
            xml_string = xml_string[first_bracket:]
            sanitization_flags.append("JUNK_PREFIX_REMOVED")
        
        # Step 3: Repair malformed XML declaration
        xml_decl_pattern = r'^(<\?xml[^>]*\?>)'
        match = re.match(xml_decl_pattern, xml_string, re.IGNORECASE)
        if match:
            decl = match.group(1)
            # Check if declaration is malformed
            if 'version' not in decl.lower() or 'encoding' not in decl.lower():
                xml_string = re.sub(xml_decl_pattern, '<?xml version="1.0" encoding="UTF-8"?>', xml_string, flags=re.IGNORECASE)
                sanitization_flags.append("XML_DECLARATION_REPAIRED")
        
        # Step 4: Replace smart/curly quotes in XML declaration with straight quotes
        smart_quotes = {''': "'", ''': "'", '"': '"', '"': '"'}
        xml_decl_end = xml_string.find('?>') + 2 if '?>' in xml_string else 100
        header = xml_string[:xml_decl_end]
        body = xml_string[xml_decl_end:]
        
        if any(sq in header for sq in smart_quotes.keys()):
            for smart, straight in smart_quotes.items():
                header = header.replace(smart, straight)
            xml_string = header + body
            sanitization_flags.append("SMART_QUOTES_FIXED")
        
        # Step 5: Escape unescaped ampersands
        # Match & not followed by known entities (amp, lt, gt, quot, apos, #)
        unescaped_amp_pattern = r'&(?!(amp|lt|gt|quot|apos|#\d+|#x[0-9a-fA-F]+);)'
        if re.search(unescaped_amp_pattern, xml_string):
            xml_string = re.sub(unescaped_amp_pattern, '&amp;', xml_string)
            sanitization_flags.append("AMPERSANDS_ESCAPED")
        
        return xml_string, sanitization_flags
    
    except Exception as e:
        print(f"Error during sanitization: {e}")
        # Return original decoded content as fallback
        try:
            return raw_bytes.decode('utf-8', errors='ignore'), ["SANITIZATION_ERROR"]
        except:
            return raw_bytes.decode('latin-1', errors='ignore'), ["SANITIZATION_ERROR"]
def parse_xml(xml_string: str) -> ET.Element:
    """
    Parse sanitized XML string into ElementTree Element.
    
    Args:
        xml_string: Sanitized XML content as string
    
    Returns:
        Root Element of the parsed XML tree
    
    Raises:
        ET.ParseError: If parsing fails even after aggressive sanitization
    """
    try:
        # First parsing attempt
        root = ET.fromstring(xml_string)
        return root
    
    except ET.ParseError as e:
        print(f"Initial parse failed: {e}. Attempting aggressive sanitization...")
        
        try:
            # Aggressive sanitization: remove non-printable characters
            # Keep only printable ASCII, newlines, tabs, and extended Unicode chars
            cleaned = ''.join(char for char in xml_string 
                            if char.isprintable() or char in ('\n', '\r', '\t') or ord(char) > 127)
            
            # Try parsing again
            root = ET.fromstring(cleaned)
            print("Parse succeeded after aggressive sanitization.")
            return root
        
        except ET.ParseError as e2:
            # Final failure - re-raise with context
            raise ET.ParseError(f"XML parsing failed after all sanitization attempts: {e2}")
def detect_xml_type(root: ET.Element) -> str:
    """
    Dynamically detect XML document type without hardcoded type names.
    
    Args:
        root: Root Element from parsed XML
    
    Returns:
        Clean snake_case string representing the XML type
    """
    # Get root tag name (strip namespace if present)
    root_tag = root.tag.split('}')[-1] if '}' in root.tag else root.tag
    root_tag_lower = root_tag.lower()
    
    # Generic root tags that don't tell us much about content
    generic_tags = {'root', 'document', 'data', 'records', 'record', 'xml'}
    
    if root_tag_lower not in generic_tags:
        # Use root tag as type identifier
        xml_type = root_tag_lower
    else:
        # Root is generic - inspect first-level children
        child_tags = []
        for child in root:
            child_tag = child.tag.split('}')[-1] if '}' in child.tag else child.tag
            if child_tag.lower() not in child_tags:
                child_tags.append(child_tag.lower())
        
        if child_tags:
            # Create fingerprint from sorted child tags
            xml_type = '_'.join(sorted(child_tags)[:3])  # Use max 3 tags to keep name manageable
        else:
            # Fallback to root tag
            xml_type = root_tag_lower
    
    # Clean to snake_case alphanumeric
    xml_type = re.sub(r'[^a-z0-9_]+', '_', xml_type)
    xml_type = re.sub(r'_+', '_', xml_type).strip('_')
    
    return xml_type
def element_to_dict(element: ET.Element) -> dict:
    """
    Recursively convert an ElementTree Element to a nested Python dict/list.
    
    Args:
        element: XML Element to convert
    
    Returns:
        Nested dictionary representing the XML structure
    """
    # Start with attributes (prefixed with @)
    result = {f"@{k}": v for k, v in element.attrib.items()}
    
    # Get text content
    text = element.text.strip() if element.text else ""
    
    # Process children
    children = list(element)
    
    if children:
        # Element has children - group by tag name
        child_dict = {}
        for child in children:
            child_tag = child.tag.split('}')[-1] if '}' in child.tag else child.tag
            child_data = element_to_dict(child)
            
            if child_tag in child_dict:
                # Multiple children with same tag -> convert to list
                if not isinstance(child_dict[child_tag], list):
                    child_dict[child_tag] = [child_dict[child_tag]]
                child_dict[child_tag].append(child_data)
            else:
                child_dict[child_tag] = child_data
        
        result.update(child_dict)
        
        # If there's text content alongside children, add it
        if text:
            result["#text"] = text
    
    elif text:
        # Element has only text, no children
        result["#text"] = text
    
    # If result only has text and no attributes, return just the text
    if len(result) == 1 and "#text" in result:
        return result["#text"]
    
    # If result is empty, return empty string
    if not result:
        return ""
    
    return result
def clean_column_name(key: str) -> str:
    """
    Clean column name to be production-ready.
    Rules:
    - Remove all '#', '@' characters
    - Replace non-alphanumeric sequences with single underscore
    - Lowercase everything
    - Strip leading and trailing underscores
    
    Args:
        key: Raw column name
    
    Returns:
        Clean column name matching ^[a-z][a-z0-9_]*[a-z0-9]$ pattern
    """
    # Remove # and @ prefixes
    key = key.replace('#', '').replace('@', '')
    
    # Lowercase
    key = key.lower()
    
    # Replace non-alphanumeric sequences with single underscore
    key = re.sub(r'[^a-z0-9]+', '_', key)
    
    # Strip leading and trailing underscores
    key = key.strip('_')
    
    # Ensure it doesn't start with a number (prepend 'col_' if it does)
    if key and key[0].isdigit():
        key = f"col_{key}"
    
    # Handle empty result
    if not key:
        key = "unknown"
    
    return key
def flatten_dict(nested: dict, parent_key: str = "", sep: str = "__") -> dict:
    """
    Flatten nested dictionary into single-level dict with path-based keys.
    
    Args:
        nested: Nested dictionary from element_to_dict
        parent_key: Current parent key path (used in recursion)
        sep: Separator for key paths (default: '__')
    
    Returns:
        Flat dictionary with clean column names
    """
    items = []
    
    for key, value in nested.items():
        # Build new key path
        new_key = f"{parent_key}{sep}{key}" if parent_key else key
        
        if isinstance(value, dict):
            # Recursively flatten nested dict
            items.extend(flatten_dict(value, new_key, sep=sep).items())
        elif isinstance(value, list):
            # Flatten list items with index
            for i, item in enumerate(value):
                indexed_key = f"{new_key}{sep}{i}"
                if isinstance(item, dict):
                    items.extend(flatten_dict(item, indexed_key, sep=sep).items())
                else:
                    items.append((indexed_key, str(item)))
        else:
            # Leaf value - convert to string
            items.append((new_key, str(value)))
    
    # Clean all column names and handle duplicates
    flat_dict = {}
    name_counts = {}
    
    for raw_key, value in items:
        clean_key = clean_column_name(raw_key)
        
        # Handle duplicate names
        if clean_key in name_counts:
            name_counts[clean_key] += 1
            clean_key = f"{clean_key}_{name_counts[clean_key]}"
        else:
            name_counts[clean_key] = 0
        
        flat_dict[clean_key] = value
    
    return flat_dict
def create_dataframe_with_metadata(rows: list, xml_type: str, is_base_table: bool = False) -> 'DataFrame':
    """
    Convert list of flattened row dicts to Spark DataFrame.
    All tables (base and child) contain ONLY business columns - no metadata.
    
    Args:
        rows: List of flattened dictionaries
        xml_type: Detected XML type for this set of rows
        is_base_table: If True, indicates this is the base patient demographics table
    
    Returns:
        Spark DataFrame with clean schema (business columns only)
    """
    if not rows:
        return None
    
    # Process rows to clean and standardize patient_id
    enriched_rows = []
    
    # Find patient_id field intelligently (could be 'patientid', 'patient_id', etc.)
    patient_id_candidates = ['patientid', 'patient_id', '_file_patient_id', 'pid', 'id']
    actual_patient_id_col = None
    
    for row in rows:
        # Look for patient ID column
        if actual_patient_id_col is None:
            for candidate in patient_id_candidates:
                if candidate in row:
                    actual_patient_id_col = candidate
                    break
        
        enriched_row = row.copy()
        
        # Rename the actual patient ID column to the standard name if needed
        if actual_patient_id_col and actual_patient_id_col != PATIENT_ID_FIELD:
            enriched_row[PATIENT_ID_FIELD] = enriched_row.get(actual_patient_id_col, '')
            # Remove the original column to avoid duplication
            if actual_patient_id_col in enriched_row and actual_patient_id_col != '_file_patient_id':
                del enriched_row[actual_patient_id_col]
        
        # Remove ALL internal metadata markers (no metadata in any table)
        enriched_row.pop('_source_file', None)
        enriched_row.pop('_file_name', None)
        enriched_row.pop('_file_patient_id', None)
        
        enriched_rows.append(enriched_row)
    
    # Create DataFrame
    df = spark.createDataFrame(enriched_rows)
    
    # Validate column names
    invalid_cols = [col for col in df.columns 
                   if col.startswith('_') or col.endswith('_') or '#' in col or '@' in col]
    
    if invalid_cols:
        raise ValueError(f"Invalid column names detected: {invalid_cols}. "
                        f"All columns must be clean (no leading/trailing underscores, no # or @).")
    
    return df
def write_base_patient_table(df: 'DataFrame', catalog: str, schema: str, patient_id_field: str):
    """
    Write the base patient demographics table with MERGE on patient_id.
    This table contains ONLY business columns - no metadata.
    
    Args:
        df: DataFrame containing only business columns and patient_id
        catalog: Output catalog name
        schema: Output schema name
        patient_id_field: Name of the patient ID column
    """
    table_name = "patientdemographics"
    full_table_name = f"{catalog}.{schema}.{table_name}"
    
    # Ensure patient_id is the first column
    if patient_id_field in df.columns:
        other_cols = [c for c in df.columns if c != patient_id_field]
        df = df.select([patient_id_field] + other_cols)
    else:
        raise ValueError(f"Patient ID field '{patient_id_field}' not found in DataFrame columns: {df.columns}")
    
    # Validate no metadata columns present
    metadata_cols = ['source_file', 'file_name', 'xml_type', 'ingested_at']
    present_metadata = [col for col in metadata_cols if col in df.columns]
    if present_metadata:
        raise ValueError(f"Base patient table must not contain metadata columns. Found: {present_metadata}")
    
    # Validate column names
    for col in df.columns:
        if col.startswith('_') or col.endswith('_') or '#' in col or '@' in col:
            raise ValueError(f"Invalid column name '{col}' in base patient table. "
                           f"Must be clean (no leading/trailing underscores, no # or @).")
    
    # Deduplicate on patient_id to prevent MERGE conflicts
    # When same patient appears in multiple files, keep the first occurrence
    initial_count = df.count()
    df = df.dropDuplicates([patient_id_field])
    deduplicated_count = df.count()
    
    if initial_count != deduplicated_count:
        print(f"  Deduplicated {initial_count - deduplicated_count} duplicate patient_id(s) (kept {deduplicated_count} unique patients)")
    
    print(f"Writing base patient table: {full_table_name} ({df.count()} rows)")
    
    # Check if table exists
    table_exists = spark.catalog.tableExists(full_table_name)
    
    if table_exists:
        # MERGE operation for upsert
        delta_table = DeltaTable.forName(spark, full_table_name)
        
        delta_table.alias("target").merge(
            df.alias("source"),
            f"target.{patient_id_field} = source.{patient_id_field}"
        ).whenMatchedUpdateAll(
        ).whenNotMatchedInsertAll(
        ).execute()
        
        print(f"  Merged into existing table: {full_table_name}")
    else:
        # First write - create table with optimizations
        df.write.format("delta") \
            .mode("overwrite") \
            .option("delta.autoOptimize.optimizeWrite", "true") \
            .option("delta.autoOptimize.autoCompact", "true") \
            .option("mergeSchema", "true") \
            .saveAsTable(full_table_name)
        
        print(f"  Created new table: {full_table_name}")
def write_child_table(df: 'DataFrame', xml_type: str, catalog: str, schema: str, patient_id_field: str):
    """
    Write a child table (non-demographics) with business columns only.
    Uses APPEND mode to support multiple records per patient.
    
    Args:
        df: DataFrame with business columns only (no metadata)
        xml_type: Detected XML type (becomes table name)
        catalog: Output catalog name
        schema: Output schema name
        patient_id_field: Name of the patient ID column
    """
    # Clean xml_type to create valid table name
    table_name = clean_column_name(xml_type)
    full_table_name = f"{catalog}.{schema}.{table_name}"
    
    # Ensure patient_id exists
    if patient_id_field not in df.columns:
        raise ValueError(f"Patient ID field '{patient_id_field}' not found in child table DataFrame")
    
    # Validate column names
    for col in df.columns:
        if col.startswith('_') or col.endswith('_') or '#' in col or '@' in col:
            raise ValueError(f"Invalid column name '{col}' in child table. "
                           f"Must be clean (no leading/trailing underscores, no # or @).")
    
    row_count = df.count()
    if row_count == 0:
        print(f"Skipping empty table: {full_table_name}")
        return
    
    print(f"Writing child table: {full_table_name} ({row_count} rows)")
    
    # Use APPEND mode - child tables can have multiple records per patient
    df.write.format("delta") \
        .mode("append") \
        .option("delta.autoOptimize.optimizeWrite", "true") \
        .option("delta.autoOptimize.autoCompact", "true") \
        .option("mergeSchema", "true") \
        .saveAsTable(full_table_name)
    
    print(f"  Appended to table: {full_table_name}")
def write_audit_record(
    file_path: str,
    file_name: str,
    file_size_bytes: int,
    xml_type: str,
    root_tag: str,
    row_count: int,
    target_table: str,
    patient_ids: list,
    process_start_time: datetime,
    process_end_time: datetime,
    sanitization_flags: list,
    parse_status: str,
    error_message: str,
    catalog: str,
    schema: str,
    audit_table_name: str
):
    """
    Write a single audit record to the audit table.
    
    Args:
        Various processing metadata fields
        parse_status: 'SUCCESS', 'FAILED', or 'SKIPPED'
    """
    # Calculate duration
    duration_seconds = (process_end_time - process_start_time).total_seconds()
    
    # Create audit record tuple with explicit types (removed: audit_id, patient_id, databricks_job_id, ingested_by)
    audit_data = (
        str(file_path),                                                 # file_path
        str(file_name),                                                 # file_name
        int(file_size_bytes),                                          # file_size_bytes
        str(xml_type) if xml_type else None,                           # xml_type
        str(root_tag) if root_tag else None,                           # root_tag
        int(row_count),                                                # row_count
        str(target_table) if target_table else None,                   # target_table
        ','.join(map(str, patient_ids[:100])) if patient_ids else None, # patient_ids
        process_start_time,                                            # process_start_time
        process_end_time,                                              # process_end_time
        float(duration_seconds),                                       # process_duration_s
        ','.join(sanitization_flags) if sanitization_flags else None,  # sanitization_flags
        str(parse_status),                                             # parse_status
        str(error_message) if error_message else None                  # error_message
    )
    
    # Create DataFrame with explicit schema
    audit_df = spark.createDataFrame([audit_data], schema=audit_schema)
    
    # Write to audit table (APPEND mode to preserve all file records)
    full_audit_table = f"{catalog}.{schema}.{audit_table_name}"
    
    audit_df.write.format("delta") \
        .mode("append") \
        .saveAsTable(full_audit_table)
    
    print(f"  Audit record written to {full_audit_table}")
def process_xml_file(file_path: str, patient_id_field: str, root_row_tag: str) -> dict:
    """
    Process a single XML file end-to-end.
    
    Args:
        file_path: Full path to XML file
        patient_id_field: Name of patient ID field
        root_row_tag: Primary XML row tag for base table
    
    Returns:
        Dictionary with processing results and metadata
    """
    result = {
        'file_path': file_path,
        'file_name': file_path.split('/')[-1],
        'status': 'FAILED',
        'error_message': None,
        'sanitization_flags': [],
        'rows_by_type': {},  # {xml_type: [row_dicts]}
        'root_tag': None,
        'patient_ids': set()
    }
    
    try:
        # Read file bytes using Spark for compatibility with Volumes
        file_df = spark.read.format("binaryFile").load(file_path)
        raw_bytes = file_df.select("content").first()[0]
        
        result['file_size_bytes'] = len(raw_bytes)
        
        # Sanitize
        xml_string, sanitization_flags = sanitize_xml(bytes(raw_bytes))
        result['sanitization_flags'] = sanitization_flags
        
        # Parse
        root = parse_xml(xml_string)
        result['root_tag'] = root.tag.split('}')[-1] if '}' in root.tag else root.tag
        
        # Detect XML type
        xml_type = detect_xml_type(root)
        
        # Convert to nested dict
        nested_dict = element_to_dict(root)
        
        # First pass: Extract patient ID from the demographics section
        file_patient_id = None
        if isinstance(nested_dict, dict):
            # Look for patient ID in the root-level demographics data
            for key, value in nested_dict.items():
                if isinstance(value, dict):
                    flat_check = flatten_dict(value)
                    for k, v in flat_check.items():
                        if 'patientid' in k.lower() and v:
                            file_patient_id = v
                            result['patient_ids'].add(file_patient_id)
                            break
                elif isinstance(value, list) and value:
                    first_item = value[0] if isinstance(value[0], dict) else {}
                    flat_check = flatten_dict(first_item)
                    for k, v in flat_check.items():
                        if 'patientid' in k.lower() and v:
                            file_patient_id = v
                            result['patient_ids'].add(file_patient_id)
                            break
                if file_patient_id:
                    break
        
        print(f"  Extracted patient ID: {file_patient_id}")
        
        # Handle different XML structures
        # If root contains list of records, process each
        if isinstance(nested_dict, dict):
            # Check if nested_dict has array children (multiple records)
            records_to_process = []
            
            # Look for the root_row_tag or process the whole dict
            for key, value in nested_dict.items():
                if isinstance(value, list):
                    # Multiple records under this tag
                    for item in value:
                        if isinstance(item, dict):
                            records_to_process.append((key, item))
                        else:
                            records_to_process.append((key, {key: item}))
                elif isinstance(value, dict):
                    records_to_process.append((key, value))
            
            # If no structured records found, treat entire doc as one record
            if not records_to_process:
                records_to_process = [(result['root_tag'], nested_dict)]
            
            # Process each record
            for record_type, record_dict in records_to_process:
                # Flatten
                flat_row = flatten_dict(record_dict)
                
                # Add internal markers for file metadata (will be used in DataFrame creation)
                flat_row['_source_file'] = file_path
                flat_row['_file_name'] = result['file_name']
                
                # Add file-level patient ID to ALL rows (even if they don't have it)
                if file_patient_id:
                    flat_row['_file_patient_id'] = file_patient_id
                
                # Determine xml_type for grouping (use record_type or detected xml_type)
                record_xml_type = clean_column_name(record_type) if record_type else xml_type
                
                # Group by xml_type
                if record_xml_type not in result['rows_by_type']:
                    result['rows_by_type'][record_xml_type] = []
                result['rows_by_type'][record_xml_type].append(flat_row)
        
        result['status'] = 'SUCCESS'
    
    except Exception as e:
        result['status'] = 'FAILED'
        result['error_message'] = str(e)
        print(f"Error processing {file_path}: {e}")
    
    return result
def main():
    """
    Main orchestration function - processes all XML files end-to-end.
    """
    print("="*80)
    print("XML PARSING PIPELINE STARTED")
    print("="*80)
    
    
    # Get XML files from DataFrame (passed from notebook)
    # Use toLocalIterator() instead of collect() to avoid memory issues with large datasets
    xml_files = [row.file_path for row in XML_FILES_DF.toLocalIterator()]
    
    if not xml_files:
        print("No XML files found. Exiting.")
        return
    
    # Processing counters
    total_files = len(xml_files)
    success_count = 0
    failed_count = 0
    skipped_count = 0
    
    # Accumulate all rows by xml_type across all files
    all_rows_by_type = {}  # {xml_type: [row_dicts]}
    
    # Process each file
    for idx, file_path in enumerate(xml_files, 1):
        print(f"\n[{idx}/{total_files}] Processing: {file_path.split('/')[-1]}")
        
        process_start = datetime.now()
        
        # Process file with error isolation
        file_result = process_xml_file(file_path, PATIENT_ID_FIELD, ROOT_ROW_TAG)
        
        process_end = datetime.now()
        
        # Accumulate rows by type
        if file_result['status'] == 'SUCCESS':
            success_count += 1
            
            for xml_type, rows in file_result['rows_by_type'].items():
                if xml_type not in all_rows_by_type:
                    all_rows_by_type[xml_type] = []
                all_rows_by_type[xml_type].extend(rows)
        else:
            failed_count += 1
        
        # Write audit record
        try:
            write_audit_record(
                file_path=file_path,
                file_name=file_result['file_name'],
                file_size_bytes=file_result.get('file_size_bytes', 0),
                xml_type=','.join(file_result['rows_by_type'].keys()) if file_result['rows_by_type'] else 'UNKNOWN',
                root_tag=file_result['root_tag'] or 'UNKNOWN',
                row_count=sum(len(rows) for rows in file_result['rows_by_type'].values()),
                target_table=','.join(file_result['rows_by_type'].keys()) if file_result['rows_by_type'] else 'NONE',
                patient_ids=list(file_result['patient_ids']),
                process_start_time=process_start,
                process_end_time=process_end,
                sanitization_flags=file_result['sanitization_flags'],
                parse_status=file_result['status'],
                error_message=file_result['error_message'],
                catalog=OUTPUT_CATALOG,
                schema=OUTPUT_SCHEMA,
                audit_table_name=AUDIT_TABLE_NAME
            )
        except Exception as e:
            print(f"  Warning: Could not write audit record: {e}")
    
    # Now write all accumulated rows to Delta tables
    print(f"\n{'='*80}")
    print("WRITING DELTA TABLES")
    print(f"{'='*80}")
    
    for xml_type, rows in all_rows_by_type.items():
        try:
            # Determine if this is the base patient table
            is_base_table = (xml_type.lower() == ROOT_ROW_TAG.lower())
            
            # Create DataFrame
            df = create_dataframe_with_metadata(rows, xml_type, is_base_table=is_base_table)
            
            if df is None:
                continue
            
            # Write to appropriate table
            if is_base_table:
                write_base_patient_table(df, OUTPUT_CATALOG, OUTPUT_SCHEMA, PATIENT_ID_FIELD)
            else:
                write_child_table(df, xml_type, OUTPUT_CATALOG, OUTPUT_SCHEMA, PATIENT_ID_FIELD)
        
        except Exception as e:
            print(f"Error writing table for xml_type '{xml_type}': {e}")
            failed_count += 1
    
    # Print summary
    print(f"\n{'='*80}")
    print("PIPELINE COMPLETED")
    print(f"{'='*80}")
    print(f"Total files: {total_files}")
    print(f"Success: {success_count}")
    print(f"Failed: {failed_count}")
    print(f"Skipped: {skipped_count}")
    print(f"\nTables created: {len(all_rows_by_type)}")
    for xml_type, rows in all_rows_by_type.items():
        print(f"  - {xml_type}: {len(rows)} rows")
    
    # Display audit table if it exists
    audit_table_name = f"{OUTPUT_CATALOG}.{OUTPUT_SCHEMA}.{AUDIT_TABLE_NAME}"
    if spark.catalog.tableExists(audit_table_name):
        print(f"\nAudit Table: {audit_table_name}")
        audit_df = spark.table(audit_table_name)
        display(audit_df.orderBy("process_start_time", ascending=False))
    else:
        print(f"\nNote: Audit table {audit_table_name} not yet created (no files processed).")
