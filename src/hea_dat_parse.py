"""
WFDB header parsing utilities for Databricks orchestration notebooks.
"""

from __future__ import annotations

import json
import os
from typing import Dict, List, Tuple

import wfdb
import numpy as np
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    StringType, StructField, StructType, 
    DoubleType, IntegerType, ArrayType
)


def list_wfdb_files(volume_path: str) -> Tuple[List[str], List[str]]:
    """
    Validate the volume path and return .hea and .dat files.
    """
    try:
        all_files = os.listdir(volume_path)
        hea_files = [f for f in all_files if f.endswith(".hea")]
        dat_files = [f for f in all_files if f.endswith(".dat")]
        return hea_files, dat_files
    except FileNotFoundError as exc:
        raise Exception(
            f"Volume path not found: {volume_path}\n"
            f"Please create the volume and upload files first:\n"
            f"  Then upload .hea/.dat files via Databricks UI"
        ) from exc


def parse_wfdb_headers(hea_files: List[str], volume_path: str) -> Tuple[List[Dict[str, str]], List[Dict[str, str]]]:
    """
    Parse WFDB headers from .hea files located in a Databricks volume.
    """
    parsed: List[Dict[str, str]] = []
    errors: List[Dict[str, str]] = []

    for hea in hea_files:
        rec_name = hea.replace(".hea", "")
        rec_path = os.path.join(volume_path, rec_name)
        try:
            header = wfdb.rdheader(rec_path)
            row: Dict[str, str] = {}
            for k, v in header.__dict__.items():
                if isinstance(v, (list, tuple)):
                    row[k] = json.dumps(v)
                elif v is None:
                    row[k] = None
                else:
                    row[k] = str(v)
            row["source_file"] = hea
            parsed.append(row)
        except Exception as e:
            errors.append({"file": hea, "error": str(e)})

    return parsed, errors


def parse_wfdb_signals(
    hea_files: List[str], 
    volume_path: str,
    max_samples: int = None
) -> Tuple[List[Dict], List[Dict[str, str]]]:
    """
    Parse WFDB signal data from .dat files located in a Databricks volume.
    
    Args:
        hea_files: List of .hea header file names
        volume_path: Path to the volume containing WFDB files
        max_samples: Maximum number of samples to read per record (None = read all)
    
    Returns:
        Tuple of (parsed_signals, errors)
        parsed_signals: List of dicts with keys: record_name, signal_index, signal_name, 
                       sample_count, sampling_freq, unit, signal_data (as list)
    """
    parsed: List[Dict] = []
    errors: List[Dict[str, str]] = []

    for hea in hea_files:
        rec_name = hea.replace(".hea", "")
        rec_path = os.path.join(volume_path, rec_name)
        try:
            # Read signal data with optional sample limit
            if max_samples:
                record = wfdb.rdsamp(rec_path, sampfrom=0, sampto=max_samples)
            else:
                record = wfdb.rdsamp(rec_path)
            
            signals, fields = record
            
            # Extract each signal as a separate row
            for sig_idx in range(signals.shape[1]):
                signal_data = signals[:, sig_idx].tolist()
                
                row = {
                    "record_name": rec_name,
                    "signal_index": sig_idx,
                    "signal_name": fields["sig_name"][sig_idx] if sig_idx < len(fields["sig_name"]) else f"signal_{sig_idx}",
                    "sample_count": len(signal_data),
                    "sampling_freq": float(fields["fs"]),
                    "unit": fields["units"][sig_idx] if sig_idx < len(fields["units"]) else None,
                    "signal_data": signal_data,
                    "source_file": hea
                }
                parsed.append(row)
                
        except Exception as e:
            errors.append({"file": hea, "error": str(e)})

    return parsed, errors


def build_wfdb_dataframe(parsed: List[Dict[str, str]], spark: SparkSession) -> DataFrame:
    """
    Build a Spark DataFrame with stable column ordering from parsed WFDB header rows.
    """
    if not parsed:
        raise Exception("No records parsed. Check your .hea files in the volume.")

    all_keys = list(dict.fromkeys(k for row in parsed for k in row.keys()))
    spark_schema = StructType([StructField(k, StringType(), True) for k in all_keys])
    rows = [tuple(r.get(k) for k in all_keys) for r in parsed]

    return spark.createDataFrame(rows, spark_schema)


def build_wfdb_signals_dataframe(parsed: List[Dict], spark: SparkSession) -> DataFrame:
    """
    Build a Spark DataFrame from parsed WFDB signal data.
    
    Schema:
        - record_name: string
        - signal_index: int
        - signal_name: string
        - sample_count: int
        - sampling_freq: double
        - unit: string
        - signal_data: array<double>
        - source_file: string
    """
    if not parsed:
        raise Exception("No signal records parsed. Check your .dat files in the volume.")

    schema = StructType([
        StructField("record_name", StringType(), True),
        StructField("signal_index", IntegerType(), True),
        StructField("signal_name", StringType(), True),
        StructField("sample_count", IntegerType(), True),
        StructField("sampling_freq", DoubleType(), True),
        StructField("unit", StringType(), True),
        StructField("signal_data", ArrayType(DoubleType()), True),
        StructField("source_file", StringType(), True)
    ])

    rows = [
        (
            row["record_name"],
            row["signal_index"],
            row["signal_name"],
            row["sample_count"],
            row["sampling_freq"],
            row["unit"],
            row["signal_data"],
            row["source_file"]
        )
        for row in parsed
    ]

    return spark.createDataFrame(rows, schema)


def write_wfdb_metadata(df: DataFrame, full_table: str) -> None:
    """
    Write the DataFrame to a Delta table using overwrite mode and schema overwrite.
    """
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(full_table)
    )
