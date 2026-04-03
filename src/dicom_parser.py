import os
import glob
import re
import datetime
import traceback
import pandas as pd
import pydicom
import pydicom.datadict
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, TimestampType


def tag_to_hex(tag):
    """
    Convert a DICOM tag to hexadecimal string representation.

    Args:
        tag: pydicom Tag object

    Returns:
        str: 8-character hex string (e.g., '00100010' for PatientName)
    """
    return "%04X%04X" % (tag.group, tag.element)


def extract_tags(ds, prefix=None):
    """
    Recursively extract all tags from a DICOM dataset, including nested Sequence elements.

    Args:
        ds: pydicom Dataset object
        prefix: Optional string prefix for nested tags

    Returns:
        dict: Flat dictionary with tag hex strings as keys and string values
    """
    items = {}
    for elem in ds:
        col_tag = tag_to_hex(elem.tag)
        col_name = col_tag
        if prefix:
            col_name = f"{prefix}__{col_tag}"

        if elem.VR == 'SQ':  # Sequence element
            sequence = elem.value
            # For each item in Sequence, enumerate and recurse
            for idx, seq_item in enumerate(sequence):
                seq_prefix = f"{col_name}__{idx+1}"
                items.update(extract_tags(seq_item, prefix=seq_prefix))
        else:
            # Store as string
            try:
                items[col_name] = str(elem.value)
            except Exception:
                items[col_name] = None
    return items


def tag_hex_to_keyword(col):
    """
    Convert hex tag column names to DICOM keywords where possible.
    Preserves nested structure prefixes (e.g., sequence indices).

    Args:
        col: Column name string (may contain __ separators for nested tags)

    Returns:
        str: Column name with hex tags replaced by keywords where available
    """
    parts = col.split("__")
    new_parts = []
    for part in parts:
        if re.fullmatch(r"[0-9A-Fa-f]{8}", part):
            try:
                keyword = pydicom.datadict.keyword_for_tag(
                    (int(part[:4], 16), int(part[4:], 16))
                )
                new_parts.append(keyword if keyword else part)
            except Exception:
                new_parts.append(part)
        else:
            new_parts.append(part)
    return "__".join(new_parts)


def write_to_delta_table(df, table_name):
    """
    Write Spark DataFrame to Delta table.

    Args:
        df: Spark DataFrame to write
        table_name: Fully qualified Delta table name (catalog.schema.table)

    Returns:
        int: Number of columns in the final schema
    """
    print("\nWriting to Delta table...")
    df.write.format('delta') \
        .mode('overwrite') \
        .option('overwriteSchema', 'true') \
        .saveAsTable(table_name)

    final_columns = len(df.columns)
    print(f"✓ Successfully wrote {df.count()} records to '{table_name}'")
    print(f"  Final schema: {final_columns} columns")

    return final_columns


def log_audit_record(catalog, schema, volume, input_source, output_table, 
                     dicom_dir, full_table_name, status, 
                     success_count=0, error_count=0, total_columns=0, 
                     error_message=None, duration_seconds=0):
    """
    Log audit record to track DICOM processing executions.
    
    Args:
        catalog: Catalog name
        schema: Schema name
        volume: Volume path
        input_source: Input source directory name
        output_table: Output table name
        dicom_dir: Full DICOM directory path
        full_table_name: Fully qualified table name
        status: 'SUCCESS' or 'FAILURE'
        success_count: Number of successfully processed files
        error_count: Number of failed files
        total_columns: Number of columns in final table
        error_message: Error details if status is FAILURE
        duration_seconds: Processing duration in seconds
    """
    spark = SparkSession.builder.getOrCreate()
    
    try:
        current_user = spark.sql("SELECT current_user() as user").collect()[0]['user']
    except:
        current_user = 'unknown'
    
    # Define explicit schema for audit DataFrame
    audit_schema = StructType([
        StructField('execution_timestamp', TimestampType(), True),
        StructField('user', StringType(), True),
        StructField('catalog', StringType(), True),
        StructField('schema', StringType(), True),
        StructField('volume', StringType(), True),
        StructField('input_source', StringType(), True),
        StructField('output_table', StringType(), True),
        StructField('dicom_directory', StringType(), True),
        StructField('full_table_name', StringType(), True),
        StructField('status', StringType(), True),
        StructField('files_processed', IntegerType(), True),
        StructField('files_failed', IntegerType(), True),
        StructField('total_columns', IntegerType(), True),
        StructField('duration_seconds', DoubleType(), True),
        StructField('error_message', StringType(), True)
    ])
    
    audit_data = [(
        datetime.datetime.now(),
        current_user,
        catalog,
        schema,
        volume,
        input_source,
        output_table,
        dicom_dir,
        full_table_name,
        status,
        success_count,
        error_count,
        total_columns,
        float(duration_seconds),
        error_message
    )]
    
    audit_df = spark.createDataFrame(audit_data, schema=audit_schema)
    audit_table = f"{catalog}.{schema}.dicom_processing_audit"
    
    # Write audit log to table (append mode)
    try:
        audit_df.write.format('delta') \
            .mode('append') \
            .option('mergeSchema', 'true') \
            .saveAsTable(audit_table)
        print(f"\n✓ Audit record written to {audit_table}")
    except Exception as e:
        print(f"\n⚠ Warning: Could not write audit record: {e}")


def process_dicom_files(dicom_directory, table_name, columns_to_exclude=None):
    """
    Main function to process DICOM files and write to Delta table.

    Args:
        dicom_directory: Path to directory containing .dcm files
        table_name: Fully qualified Delta table name (catalog.schema.table)
        columns_to_exclude: List of column names to drop from final output

    Returns:
        tuple: (success_count, error_count, total_columns)

    Raises:
        FileNotFoundError: If directory doesn't exist
        ValueError: If no DICOM files found in directory
    """
    if columns_to_exclude is None:
        columns_to_exclude = []

    print(f"Starting DICOM processing...")
    print(f"  Directory: {dicom_directory}")
    print(f"  Target table: {table_name}")

    # Validate directory exists
    if not os.path.exists(dicom_directory):
        raise FileNotFoundError(f"Directory not found: {dicom_directory}")

    # Step 1: Parse all DICOM files
    records = []
    all_tags = set()
    error_count = 0

    dcm_files = glob.glob(os.path.join(dicom_directory, '*.dcm'))
    print(f"\nFound {len(dcm_files)} DICOM files")

    # Validate that files were found
    if len(dcm_files) == 0:
        raise ValueError(
            f"No DICOM files (*.dcm) found in directory: {dicom_directory}\n"
            f"Please verify:\n"
            f"  1. The volume path is correct\n"
            f"  2. Files have .dcm extension\n"
            f"  3. You have read permissions on the directory"
        )

    for idx, file_path in enumerate(dcm_files, 1):
        try:
            ds = pydicom.dcmread(file_path, force=True)
            row = extract_tags(ds)
            
            # Only add record if we successfully extracted tags
            # Skip files with no data
            if row:
                row['file_path'] = file_path
                row['filename'] = os.path.basename(file_path)
                records.append(row)
                all_tags.update(row.keys())
            else:
                print(f"  Skipping {os.path.basename(file_path)}: No data extracted")
                error_count += 1

            if idx % 10 == 0 or idx == len(dcm_files):
                print(f"  Processed {idx}/{len(dcm_files)} files...", end='\r')
        except Exception as e:
            # Skip files that cannot be read instead of adding null records
            error_count += 1
            print(f"  Skipping {os.path.basename(file_path)}: {str(e)}")

    print(f"\n  Successfully parsed: {len(records)}")
    print(f"  Skipped (errors or no data): {error_count}")
    print(f"  Total unique tags: {len(all_tags)}")

    # Validate that at least some files were successfully processed
    if len(records) == 0:
        raise ValueError(
            f"No DICOM files could be successfully parsed.\n"
            f"  Total files found: {len(dcm_files)}\n"
            f"  Files with errors: {error_count}\n"
            f"Please check file integrity and format."
        )

    # Step 2: Build complete dataframe with all columns
    print("\nBuilding dataframe...")
    full_records = []
    for r in records:
        full_row = dict.fromkeys(all_tags, None)
        full_row.update(r)
        full_records.append(full_row)

    pdf = pd.DataFrame(full_records)

    # Step 3: Map hex tags to DICOM keywords
    print("Mapping tags to DICOM keywords...")
    column_map = {col: tag_hex_to_keyword(col) for col in pdf.columns}
    pdf = pdf.rename(columns=column_map)

    # Step 4: Drop unwanted columns
    if columns_to_exclude:
        existing_unwanted = [col for col in columns_to_exclude if col in pdf.columns]
        if existing_unwanted:
            print(f"Dropping {len(existing_unwanted)} unwanted columns: {existing_unwanted}")
            pdf = pdf.drop(columns=existing_unwanted)

    # Step 5: Convert to Spark DataFrame
    print("\nConverting to Spark DataFrame...")
    spark = SparkSession.builder.getOrCreate()
    df = spark.createDataFrame(pdf)

    # Step 6: Write to Delta table using separate function
    final_columns = write_to_delta_table(df, table_name)

    return len(records), error_count, final_columns


def process_dicom_with_audit(catalog, schema, volume, input_source, output_table, 
                             columns_to_exclude=None, dbutils=None):
    """
    Process DICOM files with comprehensive audit tracking and error handling.
    
    Args:
        catalog: Catalog name
        schema: Schema name
        volume: Volume path
        input_source: Input source directory name
        output_table: Output table name
        columns_to_exclude: Optional list of columns to exclude
        dbutils: Databricks utilities (for volume validation)
    
    Returns:
        dict: Processing results with success_count, error_count, total_columns, duration
    
    Raises:
        FileNotFoundError: If volume or directory is not accessible
        ValueError: If no DICOM files can be processed
        Exception: For unexpected errors
    """
    start_time = datetime.datetime.now()
    
    # Construct paths
    dicom_dir = f"{volume}/{input_source}"
    full_table_name = f"{catalog}.{schema}.{output_table}"
    
    spark = SparkSession.builder.getOrCreate()
    
    print("\n" + "="*60)
    print("DICOM PROCESSING STARTED")
    print("="*60)
    print(f"Start time: {start_time}")
    try:
        current_user = spark.sql('SELECT current_user() as user').collect()[0]['user']
        print(f"User: {current_user}")
    except:
        print("User: unknown")
    
    print(f"\nConfiguration:")
    print(f"  Catalog: {catalog}")
    print(f"  Schema: {schema}")
    print(f"  Volume: {volume}")
    print(f"  Input Source: {input_source}")
    print(f"  Output Table: {output_table}")
    print(f"  Input directory: {dicom_dir}")
    print(f"  Full table name: {full_table_name}")
    
    try:
        # Validate volume path exists before processing
        if dbutils is not None:
            try:
                volume_files = dbutils.fs.ls(volume)
                print(f"\n✓ Volume accessible: {volume}")
                print(f"  Contents: {len(volume_files)} items found")
                
                # Check if volume is empty
                if len(volume_files) == 0:
                    error_msg = f"Volume is empty: {volume}\nNo directories or files found."
                    log_audit_record(
                        catalog, schema, volume, input_source, output_table,
                        dicom_dir, full_table_name,
                        status='FAILURE',
                        error_message=error_msg,
                        duration_seconds=0
                    )
                    raise ValueError(error_msg)
                    
            except Exception as ve:
                error_msg = f"Volume path not accessible: {volume}\nError: {str(ve)}"
                log_audit_record(
                    catalog, schema, volume, input_source, output_table,
                    dicom_dir, full_table_name,
                    status='FAILURE',
                    error_message=error_msg,
                    duration_seconds=0
                )
                raise FileNotFoundError(error_msg)
        else:
            print("\n⚠ Warning: dbutils not provided, skipping volume validation")
        
        # Process DICOM files
        success_count, error_count, total_columns = process_dicom_files(
            dicom_directory=dicom_dir,
            table_name=full_table_name,
            columns_to_exclude=columns_to_exclude
        )
        
        end_time = datetime.datetime.now()
        duration = (end_time - start_time).total_seconds()
        
        print("\n" + "="*60)
        print("PROCESSING COMPLETE")
        print("="*60)
        print(f"End time: {end_time}")
        print(f"Duration: {duration:.2f} seconds")
        print(f"Files processed: {success_count}")
        print(f"Files failed: {error_count}")
        print(f"Table columns: {total_columns}")
        
        # Log successful execution to audit table
        log_audit_record(
            catalog, schema, volume, input_source, output_table,
            dicom_dir, full_table_name,
            status='SUCCESS',
            success_count=success_count,
            error_count=error_count,
            total_columns=total_columns,
            duration_seconds=duration
        )
        
        return {
            'success_count': success_count,
            'error_count': error_count,
            'total_columns': total_columns,
            'duration': duration,
            'table_name': full_table_name
        }
        
    except (FileNotFoundError, ValueError) as e:
        end_time = datetime.datetime.now()
        duration = (end_time - start_time).total_seconds()
        
        error_msg = str(e)
        
        print("\n" + "="*60)
        print("ERROR: PROCESSING FAILED")
        print("="*60)
        print(f"End time: {end_time}")
        print(f"Duration: {duration:.2f} seconds")
        print(f"\nError: {error_msg}")
        
        # Log failed execution to audit table
        log_audit_record(
            catalog, schema, volume, input_source, output_table,
            dicom_dir, full_table_name,
            status='FAILURE',
            error_message=error_msg,
            duration_seconds=duration
        )
        
        raise
    
    except Exception as e:
        end_time = datetime.datetime.now()
        duration = (end_time - start_time).total_seconds()
        
        error_msg = f"{type(e).__name__}: {str(e)}\n{traceback.format_exc()}"
        
        print("\n" + "="*60)
        print("ERROR: UNEXPECTED FAILURE")
        print("="*60)
        print(f"End time: {end_time}")
        print(f"Duration: {duration:.2f} seconds")
        print(f"\nError: {error_msg}")
        
        # Log unexpected error to audit table
        log_audit_record(
            catalog, schema, volume, input_source, output_table,
            dicom_dir, full_table_name,
            status='FAILURE',
            error_message=error_msg,
            duration_seconds=duration
        )
        
        raise
