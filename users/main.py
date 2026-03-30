# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "2"
# ///
# MAGIC %md
# MAGIC ## Main Entry Point
# MAGIC Auto-generated from: `/Workspace/Users/bhanulatha.vaddadhi@gmail.com/xml_parse_work`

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
dbutils.widgets.text("OUTPUT_SCHEMA", "default", "Output Schema")
dbutils.widgets.text("AUDIT_TABLE_NAME", "xml_audit_log_5", "Audit Table Name")
dbutils.widgets.text("PATIENT_ID_FIELD", "patient_id", "Patient ID Field")
dbutils.widgets.text("ROOT_ROW_TAG", "patientdemographics,patient", "Root Row Tag")

# Get configuration
output_catalog = dbutils.widgets.get("OUTPUT_CATALOG")
output_schema = dbutils.widgets.get("OUTPUT_SCHEMA")
audit_table_name = dbutils.widgets.get("AUDIT_TABLE_NAME")
full_audit_table = f"{output_catalog}.{output_schema}.{audit_table_name}"

# Query DQ results for XML files that passed validation
# Use LEFT ANTI JOIN to exclude already processed files (incremental processing)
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

# Set the audit_schema in the module
xpw.audit_schema = StructType([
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
# MAGIC select * from test3.default.xml_audit_log_5

# COMMAND ----------

dbutils.fs.ls("dbfs:/Volumes/workspace/default/test")

# COMMAND ----------

# DBTITLE 1,List all created tables
# MAGIC %sql
# MAGIC -- Show all tables in the test3.default schema
# MAGIC SHOW TABLES IN test3.default
