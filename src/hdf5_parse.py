import h5py
import pandas as pd
import logging
import os
from typing import Dict, Any, List, Optional
from datetime import datetime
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
try:
    _init_globals()
except:
    # Allow import to succeed even if not in notebook context (for testing)
    pass


def inspect_hdf5_file(
    file_path: str,
    max_depth: Optional[int] = None,
    max_items: Optional[int] = None,
    log_level: int = logging.INFO
) -> Dict[str, Any]:
    """
    Inspect the structure and metadata of an HDF5 file.

    Parameters
    ----------
    file_path : str
        Path to the HDF5 file.
    max_depth : Optional[int], default None
        Maximum depth to traverse in the HDF5 hierarchy. None means unlimited.
    max_items : Optional[int], default None
        Maximum number of items (groups/datasets) to print. None means unlimited.
    log_level : int, default logging.INFO
        Logging level for output control.

    Returns
    -------
    summary : Dict[str, Any]
        Dictionary summarizing the file:
            - total_groups: int
            - total_datasets: int
            - total_size_bytes: int
            - dataset_paths: List[str]

    Usage Example
    -------------
    summary = inspect_hdf5_file("/Volumes/hdf5/hdf5/hdf5/INCOMING/patient_care_data.h5", max_depth=3, max_items=100)
    """

    logging.basicConfig(level=log_level)
    logger = logging.getLogger("HDF5Inspector")

    summary = {
        "total_groups": 0,
        "total_datasets": 0,
        "total_size_bytes": 0,
        "dataset_paths": []
    }

    def human_readable_size(size_bytes: int) -> str:
        for unit in ['B', 'KB', 'MB', 'GB', 'TB']:
            if size_bytes < 1024:
                return f"{size_bytes:.2f} {unit}"
            size_bytes /= 1024
        return f"{size_bytes:.2f} PB"

    item_count = 0

    def visitor(name, obj, depth=0):
        nonlocal item_count
        if max_items is not None and item_count >= max_items:
            return
        if max_depth is not None and depth > max_depth:
            return

        indent = "  " * depth
        if isinstance(obj, h5py.Group):
            logger.info(f"{indent}Group: {name}")
            summary["total_groups"] += 1
        elif isinstance(obj, h5py.Dataset):
            summary["total_datasets"] += 1
            summary["dataset_paths"].append(name)
            size_bytes = obj.size * obj.dtype.itemsize
            summary["total_size_bytes"] += size_bytes
            compression = obj.compression
            chunk_shape = obj.chunks
            logger.info(
                f"{indent}Dataset: {name} | shape={obj.shape} | dtype={obj.dtype} | "
                f"compression={compression} | chunk_shape={chunk_shape} | size={human_readable_size(size_bytes)}"
            )
        # Print attributes if present
        if hasattr(obj, 'attrs') and obj.attrs:
            logger.debug(f"{indent}  Attributes: {dict(obj.attrs)}")
        item_count += 1

        # Recursively visit children if group and within depth
        if isinstance(obj, h5py.Group) and (max_depth is None or depth < max_depth):
            for key, val in obj.items():
                visitor(val.name, val, depth + 1)

    try:
        with h5py.File(file_path, "r") as f:
            visitor("/", f["/"], depth=0)
    except FileNotFoundError:
        logger.error(f"HDF5 file not found: {file_path}")
    except PermissionError:
        logger.error(f"Permission denied when accessing: {file_path}")
    except OSError as e:
        logger.error(f"Failed to open HDF5 file: {file_path} ({e})")

    logger.info(f"Summary: {summary}")
    return summary


def inspect_hdf5_to_spark(filepath, spark):
    """
    Traverse HDF5 file and return a Spark DataFrame listing groups, datasets, shapes, dtypes, and attributes.
    
    Parameters
    ----------
    filepath : str
        Path to the HDF5 file.
    spark : SparkSession
        Active Spark session.
    
    Returns
    -------
    DataFrame
        Spark DataFrame with file structure information.
    """
    records = []
    with h5py.File(filepath, "r") as f:
        root_attrs = dict(f.attrs)
        records.append({
            "type": "root",
            "name": "/",
            "shape": None,
            "dtype": None,
            "attributes": root_attrs
        })

        def _visit(name, obj):
            entry = {
                "type": "group" if isinstance(obj, h5py.Group) else "dataset",
                "name": name,
                "shape": obj.shape if isinstance(obj, h5py.Dataset) else None,
                "dtype": str(obj.dtype) if isinstance(obj, h5py.Dataset) else None,
                "attributes": dict(obj.attrs)
            }
            records.append(entry)

        f.visititems(_visit)

    df = spark.createDataFrame(records)
    return df


def parse_demographics(filepath):
    """
    Extract patient demographic data from an HDF5 file.
    
    Parameters
    ----------
    filepath : str
        Path to the HDF5 file.
    
    Returns
    -------
    DataFrame
        Pandas DataFrame with demographic data.
    """
    try:
        with h5py.File(filepath, "r") as f:
            g = f["demographics"]
            n = g["patient_id"].shape[0]
            # Efficient vectorized decoding for string fields
            patient_id = g["patient_id"][:].astype(str)
            gender = g["gender"][:].astype(str)
            blood_type = g["blood_type"][:].astype(str)
            admission_date = g["admission_date"][:].astype(str)
            df = pd.DataFrame({
                "patient_id": patient_id,
                "age": g["age"][:],
                "gender": gender,
                "blood_type": blood_type,
                "weight_kg": g["weight_kg"][:],
                "height_cm": g["height_cm"][:],
                "admission_date": admission_date,
            })
        return df
    except (KeyError, OSError, Exception) as e:
        raise RuntimeError(f"Failed to parse demographics from HDF5: {e}")


def parse_demographics_multi(hdf5_dir):
    """
    Extract patient demographic data from all HDF5 files in a directory and return a pandas DataFrame.
    
    Parameters
    ----------
    hdf5_dir : str
        Directory path containing HDF5 files.
    
    Returns
    -------
    DataFrame
        Pandas DataFrame with combined demographic data from all files.
    """
    filepaths = [
        os.path.join(hdf5_dir, fname)
        for fname in os.listdir(hdf5_dir)
        if fname.endswith(".h5")
    ]

    dfs = []
    for filepath in filepaths:
        try:
            with h5py.File(filepath, "r") as f:
                g = f["demographics"]
                patient_id = g["patient_id"][:].astype(str)
                gender = g["gender"][:].astype(str)
                blood_type = g["blood_type"][:].astype(str)
                admission_date = g["admission_date"][:].astype(str)
                df = pd.DataFrame({
                    "patient_id": patient_id,
                    "age": g["age"][:],
                    "gender": gender,
                    "blood_type": blood_type,
                    "weight_kg": g["weight_kg"][:],
                    "height_cm": g["height_cm"][:],
                    "admission_date": admission_date,
                })
                dfs.append(df)
        except (KeyError, OSError, Exception) as e:
            raise RuntimeError(f"Failed to parse demographics from HDF5 ({filepath}): {e}")

    pdf_all = pd.concat(dfs, ignore_index=True)
    return pdf_all


def write_audit_record(
    file_path: str,
    file_name: str,
    file_size_bytes: int,
    data_type: str,
    row_count: int,
    target_table: str,
    patient_ids: list,
    process_start_time: datetime,
    process_end_time: datetime,
    parse_status: str,
    error_message: str,
    catalog: str,
    schema: str,
    audit_table_name: str,
    audit_schema: StructType
):
    """
    Write a single audit record to the audit table for HDF5 processing.
    
    Args:
        file_path: Full path to HDF5 file
        file_name: Name of the file
        file_size_bytes: Size of the file in bytes
        data_type: Type of HDF5 data (e.g., 'demographics')
        row_count: Number of rows processed
        target_table: Name of the target table
        patient_ids: List of patient IDs extracted
        process_start_time: When processing started
        process_end_time: When processing ended
        parse_status: 'SUCCESS', 'FAILED', or 'SKIPPED'
        error_message: Error message if failed
        catalog: Output catalog name
        schema: Output schema name
        audit_table_name: Name of the audit table
        audit_schema: Schema for the audit table
    """
    # Calculate duration
    duration_seconds = (process_end_time - process_start_time).total_seconds()
    
    # Create audit record tuple
    audit_data = (
        str(file_path),                                                 # file_path
        str(file_name),                                                 # file_name
        int(file_size_bytes),                                          # file_size_bytes
        str(data_type) if data_type else None,                         # data_type
        int(row_count),                                                # row_count
        str(target_table) if target_table else None,                   # target_table
        ','.join(map(str, patient_ids[:100])) if patient_ids else None, # patient_ids (limit to first 100)
        process_start_time,                                            # process_start_time
        process_end_time,                                              # process_end_time
        float(duration_seconds),                                       # process_duration_s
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
