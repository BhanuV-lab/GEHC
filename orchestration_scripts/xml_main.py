# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "2"
# ///
# DBTITLE 1,Pipeline Overview
# MAGIC %md
# MAGIC ## XML Parsing Pipeline - Main Entry Point
# MAGIC
# MAGIC Auto-generated from: `/Workspace/Users/bhanulatha.vaddadhi@gmail.com/xml_parse_work`
# MAGIC
# MAGIC **Parsing Approach:**
# MAGIC - Parses XML files as-is without modifications
# MAGIC - Logs parsing errors without attempting to sanitize or fix malformed XML
# MAGIC - Writes audit records for all files (success and failure)

# COMMAND ----------

# Set up path so src/ is importable
import sys, os
sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), '..')))

# COMMAND ----------

# DBTITLE 1,Import and reload module
# Import PySpark types needed for schema definitions
from pyspark.sql.types import StructType, StructField, StringType, LongType, IntegerType, TimestampType, DoubleType

# Import the xml_parse_work module
import importlib
import src.xml_parse_work as xpw
importlib.reload(xpw)  # Reload to ensure latest changes


# COMMAND ----------

# DBTITLE 1,Pipeline configuration
# Set up configuration parameters
dbutils.widgets.text("OUTPUT_CATALOG", "test3", "Output Catalog")
dbutils.widgets.text("OUTPUT_SCHEMA", "default_1", "Output Schema")
dbutils.widgets.text("AUDIT_TABLE_NAME", "xml_audit_log_5", "Audit Table Name")
dbutils.widgets.text("PATIENT_ID_FIELD", "patient_id", "Patient ID Field")
dbutils.widgets.text("ROOT_ROW_TAG", "patientdemographics,patient", "Root Row Tag")

# Get configuration
output_catalog = dbutils.widgets.get("OUTPUT_CATALOG")
output_schema = dbutils.widgets.get("OUTPUT_SCHEMA")
audit_table_name = dbutils.widgets.get("AUDIT_TABLE_NAME")
full_audit_table = f"{output_catalog}.{output_schema}.{audit_table_name}"

# Check if audit table exists
audit_table_exists = spark.catalog.tableExists(full_audit_table)
print(f"Audit table exists: {audit_table_exists}")

# Query DQ results for XML files that passed validation
# Use LEFT ANTI JOIN to exclude already processed files (incremental processing)
if audit_table_exists:
    print("Using incremental mode - excluding already processed files")
    xml_files_df = spark.sql(f"""
        SELECT 
            dq.file_path,
            dq.processing_ts
        FROM gehc_dq_catalog.gehc_dq_schema.dq_test_results dq
        LEFT ANTI JOIN {full_audit_table} audit
            ON dq.file_path = audit.file_path
        WHERE lower(dq.file_format) = 'xml'
          AND lower(dq.status) = 'pass'
        ORDER BY dq.processing_ts
    """)
else:
    print("First run - processing all files (audit table will be created)")
    xml_files_df = spark.sql("""
        SELECT 
            dq.file_path,
            dq.processing_ts
        FROM gehc_dq_catalog.gehc_dq_schema.dq_test_results dq
        WHERE lower(dq.file_format) = 'xml'
          AND lower(dq.status) = 'pass'
        ORDER BY dq.processing_ts
    """)

# Get count of new files to process
file_count = xml_files_df.count()

if file_count == 0:
    print("✓ No new XML files to process - all files already processed")
else:
    print(f"Found {file_count} new XML files to process")

# Pass configuration to module
xpw.XML_FILES_DF = xml_files_df
xpw.OUTPUT_CATALOG = output_catalog
xpw.OUTPUT_SCHEMA = output_schema
xpw.AUDIT_TABLE_NAME = audit_table_name
xpw.PATIENT_ID_FIELD = dbutils.widgets.get("PATIENT_ID_FIELD")
xpw.ROOT_ROW_TAG = dbutils.widgets.get("ROOT_ROW_TAG")

print(f"\nConfiguration loaded:")
print(f"  New files to process: {file_count}")
print(f"  Output: {xpw.OUTPUT_CATALOG}.{xpw.OUTPUT_SCHEMA}")
print(f"  Audit Table: {xpw.AUDIT_TABLE_NAME}")
print(f"  Patient ID Field: {xpw.PATIENT_ID_FIELD}")
print(f"  Root Row Tag: {xpw.ROOT_ROW_TAG}")

# COMMAND ----------

# DBTITLE 1,Execute XML parsing pipeline
# Execute the XML parsing pipeline
# main() is accessed via xpw module reference
xpw.main()

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from test3.default_1.xml_audit_log_5
