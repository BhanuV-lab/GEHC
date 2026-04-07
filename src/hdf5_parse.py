"""
HDF5 to Delta Lake Parser - Business Logic Module
=================================================

Pure business logic functions for parsing HDF5 files into Unity Catalog Delta tables.
This module contains NO orchestration logic - only individual reusable functions.

For orchestration (workflow, looping, error handling), import these functions into
your own script or notebook and call them in the desired sequence.

AVAILABLE FUNCTIONS (organized by processing step):

STEP 1: INITIALIZATION & SETUP
    - setup_unity_catalog()
    - initialize_audit_table()
    - initialize_tracking_table()

STEP 2: FILE DISCOVERY & FILTERING
    - discover_hdf5_files_in_volume()
    - get_hdf5_file_size()
    - get_already_processed_files()

STEP 3: HDF5 PARSING & DATA EXTRACTION
    - extract_patient_ids_from_file()
    - parse_hdf5_to_dataframes()

STEP 4: SCHEMA ALIGNMENT & DELTA WRITING
    - align_child_table_schema()
    - write_demographics_to_delta()
    - write_child_table_to_delta()

STEP 5: AUDIT & TRACKING
    - record_file_processing_audit()
    - record_file_processing_status()

USAGE EXAMPLE:
    ```python
    from hdf5_parse import *
    
    # Setup
    setup_unity_catalog('hdf5', 'hdf5_schema')
    initialize_audit_table('hdf5', 'hdf5_schema', 'hdf5_audit')
    initialize_tracking_table('hdf5', 'hdf5_schema', 'dq_processed_files')
    
    # Discover and filter files
    all_files = discover_hdf5_files_in_volume('/Volumes/workspace/default/test/h5')
    processed = get_already_processed_files('hdf5', 'hdf5_schema', 'dq_processed_files')
    new_files = [f for f in all_files if f not in processed]
    
    # Process each file
    for file_path in new_files:
        demographics_df, child_tables = parse_hdf5_to_dataframes(file_path, 'patient_id')
        
        if demographics_df:
            write_demographics_to_delta(demographics_df, 'hdf5', 'hdf5_schema', 'patient_id')
        
        for table_name, table_df in child_tables:
            write_child_table_to_delta(table_df, table_name, 'hdf5', 'hdf5_schema', 'patient_id')
    ```
"""

import os
import h5py
import numpy as np
from datetime import datetime
from typing import List, Dict, Any, Optional, Tuple
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType, ArrayType
from pyspark.sql.functions import col, trim, upper
from delta.tables import DeltaTable

# ============================================================================
# CONFIGURATION
# ============================================================================

# Get or create Spark session
try:
    spark = SparkSession.builder.getOrCreate()
except Exception:
    spark = None

# Patient ID field name
PATIENT_ID_FIELD = 'patient_id'

# Audit table schema
AUDIT_SCHEMA = StructType([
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

# Tracking table schema for incremental processing
TRACKING_SCHEMA = StructType([
    StructField('file_name', StringType(), False),
    StructField('file_path', StringType(), False),
    StructField('file_size_bytes', LongType(), True),
    StructField('processing_timestamp', TimestampType(), False),
    StructField('status', StringType(), False),
    StructField('tables_created', ArrayType(StringType()), True)
])


# ============================================================================
# STEP 1: INITIALIZATION & SETUP
# ============================================================================

def setup_unity_catalog(catalog: str, schema: str) -> None:
    """
    Set up Unity Catalog environment by ensuring catalog and schema exist.
    
    Parameters
    ----------
    catalog : str
        Catalog name to create/verify
    schema : str
        Schema name to create/verify within the catalog
    """
    # Create catalog if it doesn't exist
    try:
        spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
        print(f"✓ Catalog ready: {catalog}")
    except Exception as e:
        print(f"  Note: {str(e)}")
    
    # Create schema if it doesn't exist
    try:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
        print(f"✓ Schema ready: {catalog}.{schema}")
    except Exception as e:
        print(f"  Note: {str(e)}")


def initialize_audit_table(catalog: str, schema: str, audit_table_name: str) -> None:
    """
    Initialize the audit table for tracking processing history and errors.
    
    Parameters
    ----------
    catalog : str
        Catalog name
    schema : str
        Schema name
    audit_table_name : str
        Name for the audit table
    """
    audit_table_full_name = f"{catalog}.{schema}.{audit_table_name}"
    
    if not spark.catalog.tableExists(audit_table_full_name):
        # Create empty DataFrame with audit schema
        empty_df = spark.createDataFrame([], AUDIT_SCHEMA)
        empty_df.write.format("delta").mode("overwrite").saveAsTable(audit_table_full_name)
        print(f"✓ Audit table created: {audit_table_full_name}")
    else:
        print(f"✓ Audit table exists: {audit_table_full_name}")


def initialize_tracking_table(catalog: str, schema: str, tracking_table_name: str) -> None:
    """
    Initialize the tracking table for incremental processing.
    Tracks which files have been successfully processed.
    
    Parameters
    ----------
    catalog : str
        Catalog name
    schema : str
        Schema name
    tracking_table_name : str
        Name for the tracking table
    """
    tracking_table_full_name = f"{catalog}.{schema}.{tracking_table_name}"
    
    if not spark.catalog.tableExists(tracking_table_full_name):
        # Create empty DataFrame with tracking schema
        empty_df = spark.createDataFrame([], TRACKING_SCHEMA)
        empty_df.write.format("delta").mode("overwrite").saveAsTable(tracking_table_full_name)
        print(f"✓ Tracking table created: {tracking_table_full_name}")
    else:
        print(f"✓ Tracking table exists: {tracking_table_full_name}")


# ============================================================================
# STEP 2: FILE DISCOVERY & FILTERING
# ============================================================================

def discover_hdf5_files_in_volume(volume_path: str, dbutils_instance=None) -> List[str]:
    """
    Discover all HDF5 files recursively in the given Unity Catalog volume path.
    Uses dbutils.fs for proper volume access.
    
    Parameters
    ----------
    volume_path : str
        Unity Catalog volume path (e.g., '/Volumes/catalog/schema/volume')
    dbutils_instance : optional
        DBUtils instance. If None, will try to get from global namespace
    
    Returns
    -------
    List[str]
        List of HDF5 file paths found in the volume
    """
    print(f"Discovering HDF5 files in: {volume_path}")
    hdf5_files = []
    
    # Get dbutils reference
    if dbutils_instance is None:
        try:
            # Try to get from global namespace (when called from notebook)
            dbutils_instance = globals()['dbutils']
        except KeyError:
            raise RuntimeError("dbutils not available. Pass dbutils as parameter when calling from .py file")
    
    def list_files_recursive(path: str):
        """Recursively list files using dbutils.fs.ls"""
        try:
            file_infos = dbutils_instance.fs.ls(path)
            for file_info in file_infos:
                if file_info.isDir():
                    # Recursively search subdirectories
                    list_files_recursive(file_info.path)
                elif file_info.name.endswith(('.h5', '.hdf5')):
                    # Remove dbfs: prefix to keep clean /Volumes/ paths
                    clean_path = file_info.path.replace('dbfs:', '')
                    hdf5_files.append(clean_path)
        except Exception as e:
            print(f"  Warning: Could not list directory {path}: {e}")
    
    # Start recursive search
    list_files_recursive(volume_path)
    
    print(f"Found {len(hdf5_files)} HDF5 files")
    
    # List all discovered files
    if hdf5_files:
        print("\n📁 All discovered files:")
        for i, file_path in enumerate(hdf5_files, 1):
            file_name = os.path.basename(file_path)
            print(f"  {i}. {file_name}")
        print()
    
    return hdf5_files


def get_hdf5_file_size(file_path: str) -> int:
    """
    Get the size of an HDF5 file in bytes using dbutils.
    
    Parameters
    ----------
    file_path : str
        Path to the HDF5 file
    
    Returns
    -------
    int
        File size in bytes, or 0 if unable to determine
    """
    try:
        # Remove dbfs: prefix if present
        clean_path = file_path.replace('dbfs:', '')
        # Get dbutils from global namespace
        dbutils_ref = globals().get('dbutils')
        if dbutils_ref:
            file_info = dbutils_ref.fs.ls(clean_path)[0]
            return file_info.size
        return 0
    except Exception:
        return 0


def get_already_processed_files(catalog: str, schema: str, tracking_table_name: str) -> set:
    """
    Retrieve the set of file paths that have already been successfully processed.
    Used for incremental processing to skip already processed files.
    
    Parameters
    ----------
    catalog : str
        Catalog name
    schema : str
        Schema name
    tracking_table_name : str
        Name of the tracking table
    
    Returns
    -------
    set
        Set of file paths that have been successfully processed
    """
    tracking_table_full_name = f"{catalog}.{schema}.{tracking_table_name}"
    
    if not spark.catalog.tableExists(tracking_table_full_name):
        print(f"  Note: Tracking table {tracking_table_full_name} does not exist yet")
        return set()
    
    # Read tracking table and filter for successful processing
    tracking_df = spark.table(tracking_table_full_name)
    
    # FIXED: Use .collect() for serverless compatibility (not .toLocalIterator() or .rdd)
    processed_files = [row.file_path for row in tracking_df.filter("status = 'success'").select("file_path").collect()]
    
    print(f"  Found {len(processed_files)} previously processed files")
    return set(processed_files)


# ============================================================================
# STEP 3: HDF5 PARSING & DATA EXTRACTION
# ============================================================================

def extract_patient_ids_from_file(hdf5_file_path: str) -> Dict[str, Any]:
    """
    Extract patient ID values from the demographics group in an HDF5 file.
    If patient_id dataset doesn't exist, generates IDs.
    
    Parameters
    ----------
    hdf5_file_path : str
        Path to the HDF5 file
    
    Returns
    -------
    Dict[str, Any]
        Dictionary containing:
        - 'patient_id': List of patient IDs
        - 'count': Number of patients
        - 'has_demographics': Whether demographics group exists
        - 'generated': (optional) Whether IDs were auto-generated
    """
    # Convert dbfs: path to /dbfs/ for h5py
    file_path = hdf5_file_path.replace('dbfs:', '/dbfs')
    
    with h5py.File(file_path, 'r') as f:
        if 'demographics' not in f:
            return {
                'patient_id': ['UNKNOWN'],
                'count': 0,
                'has_demographics': False
            }
        
        demo_group = f['demographics']
        
        # Check if patient_id dataset exists
        if 'patient_id' in demo_group:
            patient_ids = demo_group['patient_id'][:]
            # Convert bytes to strings if needed
            if patient_ids.dtype.kind == 'S' or patient_ids.dtype.kind == 'O':
                patient_ids = [pid.decode('utf-8') if isinstance(pid, bytes) else str(pid) for pid in patient_ids]
            else:
                patient_ids = [str(pid) for pid in patient_ids]
            
            return {
                'patient_id': patient_ids,
                'count': len(patient_ids),
                'has_demographics': True
            }
        else:
            # Generate patient IDs if not present
            # Estimate count from any dataset in demographics
            dataset_name = list(demo_group.keys())[0]
            count = len(demo_group[dataset_name])
            patient_ids = [f"PAT-{i+1:04d}" for i in range(count)]
            
            return {
                'patient_id': patient_ids,
                'count': count,
                'has_demographics': True,
                'generated': True
            }


def parse_hdf5_to_dataframes(hdf5_file_path: str, patient_id_field: str) -> Tuple[Optional[DataFrame], List[Tuple[str, DataFrame]]]:
    """
    Parse all groups in an HDF5 file and convert to Spark DataFrames.
    Returns demographics DataFrame and list of child table DataFrames.
    
    Handles 4 HDF5 structures:
    1. Column-oriented (demographics): Each dataset is a column, all same length
    2. Row-oriented: Single 2D dataset
    3. Structured arrays: Single dataset with multiple named fields (NEW)
    4. Nested patient groups: Groups containing subgroups per patient (SKIPPED)
    
    Parameters
    ----------
    hdf5_file_path : str
        Path to the HDF5 file
    patient_id_field : str
        Name of the patient ID field to use for linking tables
    
    Returns
    -------
    Tuple[Optional[DataFrame], List[Tuple[str, DataFrame]]]
        - demographics_df: DataFrame for demographics table (or None)
        - child_tables: List of (table_name, dataframe) tuples for child tables
    
    Raises
    ------
    ValueError
        If demographics group with patient_id is not found in the file
        If patient_ids contain null/empty values
        If patient_ids contain duplicates
    """
    # Convert dbfs: path to /dbfs/ for h5py
    file_path = hdf5_file_path.replace('dbfs:', '/dbfs')
    
    demographics_df = None
    child_tables = []
    
    print(f"\n📖 Parsing HDF5 file structure...")
    
    with h5py.File(file_path, 'r') as f:
        group_names = list(f.keys())
        print(f"   Found {len(group_names)} top-level groups: {group_names}")
        
        for group_name in group_names:
            group = f[group_name]
            
            if not isinstance(group, h5py.Group):
                print(f"  ⚠️  Skipping '{group_name}': not a group")
                continue
            
            print(f"\n  📂 Processing group: {group_name}")
            
            # Get all items in the group
            item_names = list(group.keys())
            if not item_names:
                print(f"     Empty group, skipping")
                continue
            
            print(f"     Items in group: {item_names}")
            
            # ================================================================
            # FIXED: Check for nested patient subgroups (e.g., clinical_notes/PAT-00001)
            # ================================================================
            first_item = group[item_names[0]]
            if isinstance(first_item, h5py.Group):
                print(f"  ⚠️  Skipping '{group_name}': contains nested patient subgroups (not supported)")
                continue
            
            # All items are datasets - parse them
            data_dict = {}
            
            # Check if this is a structured array dataset
            # Structured arrays have a single dataset with multiple named fields
            if len(item_names) == 1:
                single_item = item_names[0]
                dataset = group[single_item]
                
                # ================================================================
                # FIXED: Handle structured array datasets
                # ================================================================
                if hasattr(dataset, 'dtype') and dataset.dtype.names:
                    # This is a structured array with multiple fields
                    print(f"  🔧 Flattening structured array: {single_item} with fields {dataset.dtype.names}")
                    
                    values = dataset[:]
                    
                    # Extract each field as a separate column
                    for field_name in dataset.dtype.names:
                        field_values = values[field_name]
                        
                        # Convert bytes to strings
                        if field_values.dtype.kind == 'S' or field_values.dtype.kind == 'O':
                            field_values = [v.decode('utf-8') if isinstance(v, bytes) else str(v) for v in field_values]
                        else:
                            field_values = field_values.tolist()
                        
                        data_dict[field_name] = field_values
                    
                    # Create DataFrame from flattened structured array
                    if data_dict:
                        df = spark.createDataFrame([dict(zip(data_dict.keys(), values)) 
                                                   for values in zip(*data_dict.values())])
                        
                        # Ensure patient_id column exists
                        if patient_id_field not in df.columns:
                            print(f"     ⚠️  Warning: {patient_id_field} not found in {group_name}, skipping")
                            continue
                        
                        if group_name.lower() == 'demographics':
                            demographics_df = df
                            print(f"     ✓ Demographics table: {df.count()} rows, {len(df.columns)} columns")
                        else:
                            child_tables.append((group_name, df))
                            print(f"     ✓ Child table '{group_name}': {df.count()} rows, {len(df.columns)} columns")
                    
                    continue
            
            # ================================================================
            # Standard column-oriented datasets (original logic)
            # ================================================================
            for ds_name in item_names:
                dataset = group[ds_name]
                
                if not isinstance(dataset, h5py.Dataset):
                    print(f"     ⚠️  Skipping '{ds_name}': not a dataset")
                    continue
                
                # Read values
                values = dataset[:]
                
                # Convert bytes to strings if needed
                if values.dtype.kind == 'S' or values.dtype.kind == 'O':
                    values = [v.decode('utf-8') if isinstance(v, bytes) else str(v) for v in values]
                else:
                    values = values.tolist()
                
                data_dict[ds_name] = values
            
            # Create DataFrame from data_dict
            if data_dict:
                # Check that all columns have the same length
                lengths = {col: len(vals) for col, vals in data_dict.items()}
                unique_lengths = set(lengths.values())
                
                if len(unique_lengths) > 1:
                    print(f"     ⚠️  Warning: Columns have different lengths: {lengths}")
                    print(f"     Skipping group '{group_name}'")
                    continue
                
                # Create DataFrame
                df = spark.createDataFrame([dict(zip(data_dict.keys(), values)) 
                                           for values in zip(*data_dict.values())])
                
                # Ensure patient_id column exists
                if patient_id_field not in df.columns:
                    print(f"     ⚠️  Warning: {patient_id_field} not found in {group_name}, skipping")
                    continue
                
                # Classify as demographics or child table
                if group_name.lower() == 'demographics':
                    demographics_df = df
                    print(f"     ✓ Demographics table: {df.count()} rows, {len(df.columns)} columns")
                else:
                    child_tables.append((group_name, df))
                    print(f"     ✓ Child table '{group_name}': {df.count()} rows, {len(df.columns)} columns")
    
    print(f"\n✓ Parsing complete:")
    print(f"  - Demographics: {'Found' if demographics_df else 'Not found'}")
    print(f"  - Child tables: {len(child_tables)}")
    
    # ========================================================================
    # VALIDATION: Fail files without demographics data containing patient_id
    # ========================================================================
    if demographics_df is None:
        error_msg = (
            f"Validation failed: No demographics group with '{patient_id_field}' field found in file. "
            f"HDF5 files must contain a 'demographics' group with a '{patient_id_field}' dataset. "
            f"File rejected."
        )
        print(f"\n❌ {error_msg}")
        raise ValueError(error_msg)
    
    # ========================================================================
    # DATA QUALITY VALIDATION: Check patient_id values
    # ========================================================================
    print(f"\n🔍 Validating {patient_id_field} values...")
    
    # Collect patient_id values for validation
    patient_id_rows = demographics_df.select(patient_id_field).collect()
    patient_ids = [row[patient_id_field] for row in patient_id_rows]
    
    # Check 1: Null or empty patient_ids
    null_keywords = ['none', 'null', 'nan', '']
    invalid_ids = []
    
    for i, pid in enumerate(patient_ids):
        if pid is None:
            invalid_ids.append((i, None, 'NULL'))
        elif isinstance(pid, str):
            pid_normalized = pid.strip().lower()
            if not pid_normalized or pid_normalized in null_keywords:
                invalid_ids.append((i, pid, 'EMPTY/NULL_LIKE'))
    
    if invalid_ids:
        error_msg = (
            f"Data quality validation failed: Found {len(invalid_ids)} null or empty {patient_id_field} values. "
            f"All patients must have valid, non-empty identifiers. "
            f"\nInvalid rows (showing first 10): "
            f"{invalid_ids[:10]}"
        )
        print(f"❌ {error_msg}")
        raise ValueError(error_msg)
    
    # Check 2: Duplicate patient_ids
    unique_ids = set(patient_ids)
    if len(patient_ids) != len(unique_ids):
        from collections import Counter
        counts = Counter(patient_ids)
        duplicates = {k: v for k, v in counts.items() if v > 1}
        
        error_msg = (
            f"Data quality validation failed: Found duplicate {patient_id_field} values. "
            f"Each patient must have a unique identifier for MERGE operations. "
            f"\nDuplicate values (count): {duplicates}"
        )
        print(f"❌ {error_msg}")
        raise ValueError(error_msg)
    
    print(f"   ✓ All {len(patient_ids)} {patient_id_field} values are valid and unique")
    
    return demographics_df, child_tables


# ============================================================================
# STEP 4: SCHEMA ALIGNMENT & DELTA WRITING
# ============================================================================

def align_child_table_schema(df: DataFrame, target_table_name: str) -> DataFrame:
    """
    Align child table schema to match target Delta table or cast to StringType.
    Prevents schema evolution errors when appending data with new columns.
    
    CRITICAL FIX: Casts all columns to StringType to avoid type conflicts
    between files (e.g., DoubleType vs StringType for 'value' column).
    
    Parameters
    ----------
    df : DataFrame
        Source DataFrame to align
    target_table_name : str
        Full table name (catalog.schema.table)
    
    Returns
    -------
    DataFrame
        DataFrame with aligned schema (all columns cast to StringType)
    """
    from pyspark.sql.functions import col as spark_col
    
    # If table doesn't exist yet, cast all columns to StringType for consistency
    if not spark.catalog.tableExists(target_table_name):
        print(f"  🆕 Creating new table - casting all columns to StringType for consistency")
        select_exprs = [spark_col(field.name).cast("string").alias(field.name) for field in df.schema.fields]
        return df.select(select_exprs)
    
    # Table exists - align schema
    print(f"  🔄 Aligning schema with existing table")
    
    # Get target table schema
    target_df = spark.table(target_table_name)
    target_columns = set(target_df.columns)
    source_columns = set(df.columns)
    
    # Find columns present in source but not in target (new columns)
    new_columns = source_columns - target_columns
    if new_columns:
        print(f"     ⚠️  Warning: Source has new columns not in target: {new_columns}")
        print(f"     These will be dropped to prevent schema evolution errors")
    
    # Select only columns that exist in target table, cast to StringType
    common_columns = list(source_columns & target_columns)
    select_exprs = [spark_col(col).cast("string").alias(col) for col in common_columns]
    
    aligned_df = df.select(select_exprs)
    print(f"     ✓ Schema aligned: {len(common_columns)} columns (all StringType)")
    
    return aligned_df


def write_demographics_to_delta(
    df: DataFrame,
    catalog: str,
    schema: str,
    patient_id_field: str
) -> None:
    """
    Write demographics DataFrame to Delta table using MERGE operation.
    Updates existing patients and inserts new ones.
    
    CRITICAL FIX: MERGE INSERT only uses common columns to prevent
    schema evolution errors when source has new columns.
    
    Parameters
    ----------
    df : DataFrame
        Demographics DataFrame to write
    catalog : str
        Catalog name
    schema : str
        Schema name
    patient_id_field : str
        Name of the patient ID field for MERGE condition
    """
    table_name = f"{catalog}.{schema}.demographics"
    
    print(f"\n💾 Writing demographics table: {table_name}")
    
    # Cast all columns to StringType for consistency
    from pyspark.sql.functions import col as spark_col
    string_df = df.select([spark_col(field.name).cast("string").alias(field.name) for field in df.schema.fields])
    
    if not spark.catalog.tableExists(table_name):
        # First time: create table
        string_df.write.format("delta").mode("overwrite").saveAsTable(table_name)
        print(f"  ✓ Created demographics table with {string_df.count()} patients")
    else:
        # Table exists: MERGE operation
        delta_table = DeltaTable.forName(spark, table_name)
        
        # Get column lists
        target_columns = set(delta_table.toDF().columns)
        source_columns = set(string_df.columns)
        
        # ================================================================
        # CRITICAL FIX: Use only common columns for MERGE INSERT
        # ================================================================
        common_columns = target_columns & source_columns
        
        print(f"  📊 MERGE operation:")
        print(f"     - Target columns: {len(target_columns)}")
        print(f"     - Source columns: {len(source_columns)}")
        print(f"     - Common columns: {len(common_columns)}")
        
        if source_columns - target_columns:
            print(f"     ⚠️  New columns in source (will NOT be inserted): {source_columns - target_columns}")
        
        # Build update and insert expressions using only common columns
        update_set = {col: f"source.{col}" for col in common_columns if col != patient_id_field}
        
        # FIXED: Insert only common columns (not all source columns)
        insert_set = {col: f"source.{col}" for col in (common_columns | {patient_id_field})}
        
        # Execute MERGE
        delta_table.alias("target").merge(
            string_df.alias("source"),
            f"target.{patient_id_field} = source.{patient_id_field}"
        ).whenMatchedUpdate(
            set=update_set
        ).whenNotMatchedInsert(
            values=insert_set
        ).execute()
        
        print(f"  ✓ MERGE complete for demographics table")


def write_child_table_to_delta(
    df: DataFrame,
    table_name: str,
    catalog: str,
    schema: str,
    patient_id_field: str
) -> None:
    """
    Write child table DataFrame to Delta table using APPEND operation.
    Multiple rows per patient are allowed.
    
    CRITICAL FIX: Calls align_child_table_schema() to cast all columns
    to StringType before appending, preventing schema conflicts.
    
    Parameters
    ----------
    df : DataFrame
        Child table DataFrame to write
    table_name : str
        Name of the child table (without catalog.schema prefix)
    catalog : str
        Catalog name
    schema : str
        Schema name
    patient_id_field : str
        Name of the patient ID field (for logging)
    """
    full_table_name = f"{catalog}.{schema}.{table_name}"
    
    print(f"\n💾 Writing child table: {full_table_name}")
    
    # ================================================================
    # CRITICAL FIX: Align schema before appending
    # ================================================================
    aligned_df = align_child_table_schema(df, full_table_name)
    
    # Append to table
    aligned_df.write.format("delta").mode("append").saveAsTable(full_table_name)
    
    print(f"  ✓ Appended {aligned_df.count()} rows to {table_name}")


# ============================================================================
# STEP 5: AUDIT & TRACKING
# ============================================================================

def record_file_processing_audit(
    file_info: Dict[str, Any],
    status: str,
    tables_created: List[str],
    error_message: Optional[str],
    catalog: str,
    schema: str,
    audit_table_name: str
) -> None:
    """
    Record a processing audit entry for an HDF5 file.
    Logs processing status, duration, tables created, and any errors.
    
    Parameters
    ----------
    file_info : Dict[str, Any]
        Dictionary containing file metadata (path, size, start time, etc.)
    status : str
        Processing status ('SUCCESS' or 'FAILED')
    tables_created : List[str]
        List of table names that were created/updated
    error_message : Optional[str]
        Error message if processing failed, None otherwise
    catalog : str
        Catalog name
    schema : str
        Schema name
    audit_table_name : str
        Name of the audit table
    """
    audit_table_full_name = f"{catalog}.{schema}.{audit_table_name}"
    
    end_time = datetime.now()
    duration_seconds = int((end_time - file_info['start_time']).total_seconds())
    
    audit_data = [{
        'file_name': file_info['file_name'],
        'file_path': file_info['file_path'],
        'file_size_bytes': file_info['file_size'],
        'status': status,
        'tables_created': tables_created,
        'error_message': error_message,
        'process_start_time': file_info['start_time'],
        'process_end_time': end_time,
        'processing_duration_seconds': duration_seconds
    }]
    
    audit_df = spark.createDataFrame(audit_data, AUDIT_SCHEMA)
    audit_df.write.format("delta").mode("append").saveAsTable(audit_table_full_name)
    
    print(f"  📝 Audit record written: {status} ({duration_seconds}s)")


def record_file_processing_status(
    file_info: Dict[str, Any],
    status: str,
    tables_created: List[str],
    catalog: str,
    schema: str,
    tracking_table_name: str
) -> None:
    """
    Record the processing status of an HDF5 file in the tracking table.
    Used for incremental processing to skip already processed files.
    
    Parameters
    ----------
    file_info : Dict[str, Any]
        Dictionary containing file metadata (path, size, etc.)
    status : str
        Processing status ('success' or 'failed')
    tables_created : List[str]
        List of table names that were created/updated
    catalog : str
        Catalog name
    schema : str
        Schema name
    tracking_table_name : str
        Name of the tracking table
    """
    tracking_table_full_name = f"{catalog}.{schema}.{tracking_table_name}"
    
    tracking_data = [{
        'file_name': file_info['file_name'],
        'file_path': file_info['file_path'],
        'file_size_bytes': file_info['file_size'],
        'processing_timestamp': datetime.now(),
        'status': status,
        'tables_created': tables_created
    }]
    
    tracking_df = spark.createDataFrame(tracking_data, TRACKING_SCHEMA)
    tracking_df.write.format("delta").mode("append").saveAsTable(tracking_table_full_name)
    
    print(f"  ✓ Tracking record written: {status}")