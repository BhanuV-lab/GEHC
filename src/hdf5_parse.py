"""HDF5 to Delta Lake Parser - Business Logic Module

Pure business logic functions for parsing HDF5 files into Unity Catalog Delta tables.
This module contains NO orchestration logic - only individual reusable functions.
"""

import os
import h5py
from datetime import datetime
from typing import List, Dict, Any, Optional, Tuple
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType, ArrayType
from pyspark.sql.functions import col
from delta.tables import DeltaTable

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


# STEP 1: INITIALIZATION & SETUP

def setup_unity_catalog(catalog: str, schema: str) -> None:
    """Set up Unity Catalog environment by ensuring catalog and schema exist."""
    try:
        spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
        print(f"✓ Catalog ready: {catalog}")
    except Exception as e:
        print(f"  Note: {str(e)}")
    
    try:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
        print(f"✓ Schema ready: {catalog}.{schema}")
    except Exception as e:
        print(f"  Note: {str(e)}")


def initialize_audit_table(catalog: str, schema: str, audit_table_name: str) -> None:
    """Initialize the audit table for tracking processing history and errors."""
    audit_table_full_name = f"{catalog}.{schema}.{audit_table_name}"
    
    if not spark.catalog.tableExists(audit_table_full_name):
        empty_df = spark.createDataFrame([], AUDIT_SCHEMA)
        empty_df.write.format("delta").mode("overwrite").saveAsTable(audit_table_full_name)
        print(f"✓ Audit table created: {audit_table_full_name}")
    else:
        print(f"✓ Audit table exists: {audit_table_full_name}")


# STEP 2: FILE DISCOVERY

def get_hdf5_file_size(file_path: str) -> int:
    """Get the size of an HDF5 file in bytes."""
    try:
        clean_path = file_path.replace('dbfs:', '')
        dbutils_ref = globals().get('dbutils')
        if dbutils_ref:
            file_info = dbutils_ref.fs.ls(clean_path)[0]
            return file_info.size
        return 0
    except Exception:
        return 0
# STEP 3: HDF5 PARSING & DATA EXTRACTION

def parse_hdf5_to_dataframes(hdf5_file_path: str, patient_id_field: str) -> Tuple[Optional[DataFrame], List[Tuple[str, DataFrame]]]:
    """Parse all groups in an HDF5 file and convert to Spark DataFrames.
    
    Returns demographics DataFrame and list of child table DataFrames.
    Handles column-oriented, row-oriented, structured arrays, and nested groups.
    """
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
            
            item_names = list(group.keys())
            if not item_names:
                print(f"     Empty group, skipping")
                continue
            
            print(f"     Items in group: {item_names}")
            
            # Check for nested patient subgroups
            first_item = group[item_names[0]]
            if isinstance(first_item, h5py.Group):
                print(f"  ⚠️  Skipping '{group_name}': contains nested patient subgroups (not supported)")
                continue
            
            data_dict = {}
            
            # Check if this is a structured array dataset
            if len(item_names) == 1:
                single_item = item_names[0]
                dataset = group[single_item]
                
                if hasattr(dataset, 'dtype') and dataset.dtype.names:
                    print(f"  🔧 Flattening structured array: {single_item} with fields {dataset.dtype.names}")
                    
                    values = dataset[:]
                    
                    for field_name in dataset.dtype.names:
                        field_values = values[field_name]
                        
                        if field_values.dtype.kind == 'S' or field_values.dtype.kind == 'O':
                            field_values = [v.decode('utf-8') if isinstance(v, bytes) else str(v) for v in field_values]
                        else:
                            field_values = field_values.tolist()
                        
                        data_dict[field_name] = field_values
                    
                    if data_dict:
                        df = spark.createDataFrame([dict(zip(data_dict.keys(), values)) 
                                                   for values in zip(*data_dict.values())])
                        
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
            
            # Standard column-oriented datasets
            for ds_name in item_names:
                dataset = group[ds_name]
                
                if not isinstance(dataset, h5py.Dataset):
                    print(f"     ⚠️  Skipping '{ds_name}': not a dataset")
                    continue
                
                values = dataset[:]
                
                if values.dtype.kind == 'S' or values.dtype.kind == 'O':
                    values = [v.decode('utf-8') if isinstance(v, bytes) else str(v) for v in values]
                else:
                    values = values.tolist()
                
                data_dict[ds_name] = values
            
            if data_dict:
                lengths = {col: len(vals) for col, vals in data_dict.items()}
                unique_lengths = set(lengths.values())
                
                if len(unique_lengths) > 1:
                    print(f"     ⚠️  Warning: Columns have different lengths: {lengths}")
                    print(f"     Skipping group '{group_name}'")
                    continue
                
                df = spark.createDataFrame([dict(zip(data_dict.keys(), values)) 
                                           for values in zip(*data_dict.values())])
                
                if patient_id_field not in df.columns:
                    print(f"     ⚠️  Warning: {patient_id_field} not found in {group_name}, skipping")
                    continue
                
                if group_name.lower() == 'demographics':
                    demographics_df = df
                    print(f"     ✓ Demographics table: {df.count()} rows, {len(df.columns)} columns")
                else:
                    child_tables.append((group_name, df))
                    print(f"     ✓ Child table '{group_name}': {df.count()} rows, {len(df.columns)} columns")
    
    print(f"\n✓ Parsing complete:")
    print(f"  - Demographics: {'Found' if demographics_df else 'Not found'}")
    print(f"  - Child tables: {len(child_tables)}")
    
    # Validation: Fail files without demographics data containing patient_id
    if demographics_df is None:
        error_msg = (
            f"Validation failed: No demographics group with '{patient_id_field}' field found in file. "
            f"HDF5 files must contain a 'demographics' group with a '{patient_id_field}' dataset. "
            f"File rejected."
        )
        print(f"\n❌ {error_msg}")
        raise ValueError(error_msg)
    
    # Data quality validation: Check patient_id values
    print(f"\n🔍 Validating {patient_id_field} values...")
    
    patient_id_rows = demographics_df.select(patient_id_field).collect()
    patient_ids = [row[patient_id_field] for row in patient_id_rows]
    
    # Check for null or empty patient_ids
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
            f"\nInvalid rows (showing first 10): {invalid_ids[:10]}"
        )
        print(f"❌ {error_msg}")
        raise ValueError(error_msg)
    
    # Check for duplicate patient_ids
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


# STEP 4: SCHEMA ALIGNMENT & DELTA WRITING

def align_child_table_schema(df: DataFrame, target_table_name: str) -> DataFrame:
    """Align child table schema to match target Delta table or cast to StringType.
    
    Prevents schema evolution errors when appending data with new columns.
    Casts all columns to StringType to avoid type conflicts between files.
    """
    from pyspark.sql.functions import col as spark_col
    
    if not spark.catalog.tableExists(target_table_name):
        print(f"  🆕 Creating new table - casting all columns to StringType for consistency")
        select_exprs = [spark_col(field.name).cast("string").alias(field.name) for field in df.schema.fields]
        return df.select(select_exprs)
    
    print(f"  🔄 Aligning schema with existing table")
    
    target_df = spark.table(target_table_name)
    target_columns = set(target_df.columns)
    source_columns = set(df.columns)
    
    new_columns = source_columns - target_columns
    if new_columns:
        print(f"     ⚠️  Warning: Source has new columns not in target: {new_columns}")
        print(f"     These will be dropped to prevent schema evolution errors")
    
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
    """Write demographics DataFrame to Delta table using MERGE operation.
    
    Updates existing patients and inserts new ones.
    MERGE INSERT only uses common columns to prevent schema evolution errors.
    """
    table_name = f"{catalog}.{schema}.demographics"
    
    print(f"\n💾 Writing demographics table: {table_name}")
    
    from pyspark.sql.functions import col as spark_col
    string_df = df.select([spark_col(field.name).cast("string").alias(field.name) for field in df.schema.fields])
    
    if not spark.catalog.tableExists(table_name):
        string_df.write.format("delta").mode("overwrite").saveAsTable(table_name)
        print(f"  ✓ Created demographics table with {string_df.count()} patients")
    else:
        delta_table = DeltaTable.forName(spark, table_name)
        
        target_columns = set(delta_table.toDF().columns)
        source_columns = set(string_df.columns)
        common_columns = target_columns & source_columns
        
        print(f"  📊 MERGE operation:")
        print(f"     - Target columns: {len(target_columns)}")
        print(f"     - Source columns: {len(source_columns)}")
        print(f"     - Common columns: {len(common_columns)}")
        
        if source_columns - target_columns:
            print(f"     ⚠️  New columns in source (will NOT be inserted): {source_columns - target_columns}")
        
        update_set = {col: f"source.{col}" for col in common_columns if col != patient_id_field}
        insert_set = {col: f"source.{col}" for col in (common_columns | {patient_id_field})}
        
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
    """Write child table DataFrame to Delta table using APPEND operation.
    
    Multiple rows per patient are allowed.
    Calls align_child_table_schema() to cast all columns to StringType before appending.
    """
    full_table_name = f"{catalog}.{schema}.{table_name}"
    
    print(f"\n💾 Writing child table: {full_table_name}")
    
    aligned_df = align_child_table_schema(df, full_table_name)
    aligned_df.write.format("delta").mode("append").saveAsTable(full_table_name)
    
    print(f"  ✓ Appended {aligned_df.count()} rows to {table_name}")


# STEP 5: AUDIT & TRACKING

def record_file_processing_audit(
    file_info: Dict[str, Any],
    status: str,
    tables_created: List[str],
    error_message: Optional[str],
    catalog: str,
    schema: str,
    audit_table_name: str
) -> None:
    """Record a processing audit entry for an HDF5 file."""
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


