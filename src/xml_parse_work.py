"""XML to Delta Lake Parser - Business Logic Module

Pure business logic functions for parsing XML files into Unity Catalog Delta tables.
This module contains NO orchestration logic - only individual reusable functions.
"""

import re
import xml.etree.ElementTree as ET
from datetime import datetime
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


# Audit table schema definition
AUDIT_SCHEMA = StructType([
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


def discover_xml_files(volume_path: str) -> list:
    """Discover all XML files recursively in the volume."""
    xml_files = []
    
    def list_files_recursive(path: str):
        try:
            items = dbutils.fs.ls(path)
            for item in items:
                if item.isDir():
                    list_files_recursive(item.path)
                elif item.name.lower().endswith('.xml'):
                    clean_path = item.path.replace('dbfs:', '')
                    xml_files.append(clean_path)
        except Exception as e:
            print(f"  Warning: Could not list directory {path}: {e}")
    
    list_files_recursive(volume_path)
    
    print(f"Found {len(xml_files)} XML files")
    if xml_files:
        print("\n📁 All discovered files:")
        for i, file_path in enumerate(xml_files, 1):
            file_name = file_path.split('/')[-1]
            print(f"  {i}. {file_name}")
        print()
    
    return xml_files


def parse_xml(raw_bytes: bytes) -> ET.Element:
    """Parse raw XML bytes into ElementTree Element."""
    try:
        try:
            xml_string = raw_bytes.decode('utf-8')
        except UnicodeDecodeError:
            xml_string = raw_bytes.decode('latin-1')
        
        root = ET.fromstring(xml_string)
        return root
    
    except ET.ParseError as e:
        raise ET.ParseError(f"XML parsing failed: {e}")
    except Exception as e:
        raise Exception(f"Unexpected error during XML parsing: {e}")


def detect_xml_type(root: ET.Element) -> str:
    """Dynamically detect XML document type without hardcoded type names."""
    root_tag = root.tag.split('}')[-1] if '}' in root.tag else root.tag
    root_tag_lower = root_tag.lower()
    
    generic_tags = {'root', 'document', 'data', 'records', 'record', 'xml'}
    
    if root_tag_lower not in generic_tags:
        xml_type = root_tag_lower
    else:
        child_tags = []
        for child in root:
            child_tag = child.tag.split('}')[-1] if '}' in child.tag else child.tag
            if child_tag.lower() not in child_tags:
                child_tags.append(child_tag.lower())
        
        if child_tags:
            xml_type = '_'.join(sorted(child_tags)[:3])
        else:
            xml_type = root_tag_lower
    
    xml_type = re.sub(r'[^a-z0-9_]+', '_', xml_type)
    xml_type = re.sub(r'_+', '_', xml_type).strip('_')
    
    return xml_type


def element_to_dict(element: ET.Element) -> dict:
    """Recursively convert an ElementTree Element to a nested Python dict/list."""
    result = {f"@{k}": v for k, v in element.attrib.items()}
    
    text = element.text.strip() if element.text else ""
    children = list(element)
    
    if children:
        child_dict = {}
        for child in children:
            child_tag = child.tag.split('}')[-1] if '}' in child.tag else child.tag
            child_data = element_to_dict(child)
            
            if child_tag in child_dict:
                if not isinstance(child_dict[child_tag], list):
                    child_dict[child_tag] = [child_dict[child_tag]]
                child_dict[child_tag].append(child_data)
            else:
                child_dict[child_tag] = child_data
        
        result.update(child_dict)
        
        if text:
            result["#text"] = text
    
    elif text:
        result["#text"] = text
    
    if len(result) == 1 and "#text" in result:
        return result["#text"]
    
    if not result:
        return ""
    
    return result


def clean_column_name(key: str) -> str:
    """Clean column name to be production-ready."""
    key = key.replace('#', '').replace('@', '')
    key = key.lower()
    key = re.sub(r'[^a-z0-9]+', '_', key)
    key = key.strip('_')
    
    if key and key[0].isdigit():
        key = f"col_{key}"
    
    if not key:
        key = "unknown"
    
    return key


def flatten_dict(nested: dict, parent_key: str = "", sep: str = "__") -> dict:
    """Flatten nested dictionary into single-level dict with path-based keys."""
    items = []
    
    for key, value in nested.items():
        new_key = f"{parent_key}{sep}{key}" if parent_key else key
        
        if isinstance(value, dict):
            items.extend(flatten_dict(value, new_key, sep=sep).items())
        elif isinstance(value, list):
            for i, item in enumerate(value):
                indexed_key = f"{new_key}{sep}{i}"
                if isinstance(item, dict):
                    items.extend(flatten_dict(item, indexed_key, sep=sep).items())
                else:
                    items.append((indexed_key, str(item)))
        else:
            items.append((new_key, str(value)))
    
    flat_dict = {}
    name_counts = {}
    
    for raw_key, value in items:
        clean_key = clean_column_name(raw_key)
        
        if clean_key in name_counts:
            name_counts[clean_key] += 1
            clean_key = f"{clean_key}_{name_counts[clean_key]}"
        else:
            name_counts[clean_key] = 0
        
        flat_dict[clean_key] = value
    
    return flat_dict


def create_dataframe_with_metadata(rows: list, xml_type: str, patient_id_field: str, is_base_table: bool = False):
    """Convert list of flattened row dicts to Spark DataFrame.
    
    All tables contain ONLY business columns - no metadata.
    """
    if not rows:
        return None
    
    enriched_rows = []
    
    patient_id_candidates = ['patientid', 'patient_id', '_file_patient_id', 'pid', 'id']
    actual_patient_id_col = None
    
    for row in rows:
        if actual_patient_id_col is None:
            for candidate in patient_id_candidates:
                if candidate in row:
                    actual_patient_id_col = candidate
                    break
        
        enriched_row = row.copy()
        
        if actual_patient_id_col and actual_patient_id_col != patient_id_field:
            enriched_row[patient_id_field] = enriched_row.get(actual_patient_id_col, '')
            if actual_patient_id_col in enriched_row and actual_patient_id_col != '_file_patient_id':
                del enriched_row[actual_patient_id_col]
        
        enriched_row.pop('_source_file', None)
        enriched_row.pop('_file_name', None)
        enriched_row.pop('_file_patient_id', None)
        
        enriched_rows.append(enriched_row)
    
    df = spark.createDataFrame(enriched_rows)
    
    invalid_cols = [col for col in df.columns 
                   if col.startswith('_') or col.endswith('_') or '#' in col or '@' in col]
    
    if invalid_cols:
        raise ValueError(f"Invalid column names detected: {invalid_cols}. "
                        f"All columns must be clean (no leading/trailing underscores, no # or @).")
    
    return df


def create_audit_table_if_not_exists(catalog: str, schema: str, audit_table_name: str):
    """Create the audit table if it doesn't exist."""
    full_audit_table = f"{catalog}.{schema}.{audit_table_name}"
    
    if not spark.catalog.tableExists(full_audit_table):
        print(f"Creating audit table: {full_audit_table}")
        
        empty_audit_df = spark.createDataFrame([], schema=AUDIT_SCHEMA)
        
        empty_audit_df.write.format("delta") \
            .mode("overwrite") \
            .option("delta.autoOptimize.optimizeWrite", "true") \
            .option("delta.autoOptimize.autoCompact", "true") \
            .saveAsTable(full_audit_table)
        
        print(f"  ✓ Audit table created: {full_audit_table}")
    else:
        print(f"  ✓ Audit table exists: {full_audit_table}")


def write_base_patient_table(df, catalog: str, schema: str, patient_id_field: str):
    """Write the base patient demographics table with MERGE on patient_id."""
    table_name = "patientdemographics"
    full_table_name = f"{catalog}.{schema}.{table_name}"
    
    if patient_id_field in df.columns:
        other_cols = [c for c in df.columns if c != patient_id_field]
        df = df.select([patient_id_field] + other_cols)
    else:
        raise ValueError(f"Patient ID field '{patient_id_field}' not found in DataFrame columns: {df.columns}")
    
    metadata_cols = ['source_file', 'file_name', 'xml_type', 'ingested_at']
    present_metadata = [col for col in metadata_cols if col in df.columns]
    if present_metadata:
        raise ValueError(f"Base patient table must not contain metadata columns. Found: {present_metadata}")
    
    for col in df.columns:
        if col.startswith('_') or col.endswith('_') or '#' in col or '@' in col:
            raise ValueError(f"Invalid column name '{col}' in base patient table. "
                           f"Must be clean (no leading/trailing underscores, no # or @).")
    
    initial_count = df.count()
    df = df.dropDuplicates([patient_id_field])
    deduplicated_count = df.count()
    
    if initial_count != deduplicated_count:
        print(f"  Deduplicated {initial_count - deduplicated_count} duplicate patient_id(s) (kept {deduplicated_count} unique patients)")
    
    print(f"Writing base patient table: {full_table_name} ({df.count()} rows)")
    
    table_exists = spark.catalog.tableExists(full_table_name)
    
    if table_exists:
        delta_table = DeltaTable.forName(spark, full_table_name)
        
        delta_table.alias("target").merge(
            df.alias("source"),
            f"target.{patient_id_field} = source.{patient_id_field}"
        ).whenMatchedUpdateAll(
        ).whenNotMatchedInsertAll(
        ).execute()
        
        print(f"  ✓ Merged into existing table: {full_table_name}")
    else:
        df.write.format("delta") \
            .mode("overwrite") \
            .option("delta.autoOptimize.optimizeWrite", "true") \
            .option("delta.autoOptimize.autoCompact", "true") \
            .option("mergeSchema", "true") \
            .saveAsTable(full_table_name)
        
        print(f"  ✓ Created new table: {full_table_name}")


def write_child_table(df, xml_type: str, catalog: str, schema: str, patient_id_field: str):
    """Write a child table (non-demographics) with business columns only."""
    table_name = clean_column_name(xml_type)
    full_table_name = f"{catalog}.{schema}.{table_name}"
    
    if patient_id_field not in df.columns:
        raise ValueError(f"Patient ID field '{patient_id_field}' not found in child table DataFrame")
    
    for col in df.columns:
        if col.startswith('_') or col.endswith('_') or '#' in col or '@' in col:
            raise ValueError(f"Invalid column name '{col}' in child table. "
                           f"Must be clean (no leading/trailing underscores, no # or @).")
    
    row_count = df.count()
    if row_count == 0:
        print(f"Skipping empty table: {full_table_name}")
        return
    
    print(f"Writing child table: {full_table_name} ({row_count} rows)")
    
    df.write.format("delta") \
        .mode("append") \
        .option("delta.autoOptimize.optimizeWrite", "true") \
        .option("delta.autoOptimize.autoCompact", "true") \
        .option("mergeSchema", "true") \
        .saveAsTable(full_table_name)
    
    print(f"  ✓ Appended to table: {full_table_name}")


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
    parse_status: str,
    error_message: str,
    catalog: str,
    schema: str,
    audit_table_name: str
):
    """Write a single audit record to the audit table."""
    duration_seconds = (process_end_time - process_start_time).total_seconds()
    
    audit_data = (
        str(file_path),
        str(file_name),
        int(file_size_bytes),
        str(xml_type) if xml_type else None,
        str(root_tag) if root_tag else None,
        int(row_count),
        str(target_table) if target_table else None,
        ','.join(map(str, patient_ids[:100])) if patient_ids else None,
        process_start_time,
        process_end_time,
        float(duration_seconds),
        None,
        str(parse_status),
        str(error_message) if error_message else None
    )
    
    audit_df = spark.createDataFrame([audit_data], schema=AUDIT_SCHEMA)
    
    full_audit_table = f"{catalog}.{schema}.{audit_table_name}"
    
    audit_df.write.format("delta") \
        .mode("append") \
        .saveAsTable(full_audit_table)
    
    print(f"  ✓ Audit record written")