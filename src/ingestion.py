# MAGIC %md
# MAGIC # RAW XML Ingestion Pipeline
# MAGIC Ingests XML files from Volume, validates structure, routes bad files to quarantine.

import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
import xml.etree.ElementTree as ET

# Pipeline configuration
source_path = spark.conf.get("source_volume_path", "/Volumes/tpcdi/tmnas_dev_test/tmnas_dev/files")
quarantine_path = spark.conf.get("quarantine_volume_path", "/Volumes/tpcdi/tmnas_dev_test/tmnas_dev/quarantine")

# ============================================================
# STEP 1: Ingest raw files as binary (capture everything)
# ============================================================
@dlt.table(
    name="raw_xml_binary",
    comment="Raw binary ingestion of all XML files from landing zone",
    temporary=True
)
def raw_xml_binary():
    """Read all files as binary to capture content regardless of XML validity."""
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "binaryFile")
        .option("cloudFiles.includeExistingFiles", "true")
        .option("pathGlobFilter", "*.xml")
        .load(source_path)
        .select(
            F.col("path").alias("file_path"),
            F.col("content").cast("string").alias("raw_content"),
            F.col("modificationTime").alias("file_modified_time"),
            F.col("length").alias("file_size_bytes")
        )
    )

# ============================================================
# STEP 2: Validate XML and extract metadata
# ============================================================
@F.udf(returnType=StringType())
def validate_xml(content):
    """Returns None if valid XML, error message if invalid."""
    if content is None:
        return "NULL_CONTENT"
    try:
        ET.fromstring(content)
        return None  # Valid
    except ET.ParseError as e:
        return str(e)
    except Exception as e:
        return f"UNEXPECTED_ERROR: {str(e)}"

@F.udf(returnType=StringType())
def extract_root_element(content):
    """Extract root element name from XML to determine type."""
    try:
        root = ET.fromstring(content)
        # Strip namespace if present
        tag = root.tag
        if "}" in tag:
            tag = tag.split("}")[1]
        return tag
    except:
        return None

@F.udf(returnType=StringType())
def extract_xml_type(root_element):
    """Map root element to insurance XML type."""
    if root_element is None:
        return "UNKNOWN"
    mapping = {
        "PersonalAutoPolicy": "PersonalAuto",
        "PersonalAuto": "PersonalAuto",
        "CommercialPolicy": "Commercial",
        "Commercial": "Commercial",
        "AccidentAndHealth": "AccidentAndHealth",
        "AccidentHealth": "AccidentAndHealth",
        "EnvironmentalPackage": "Environmental",
        "EnvironmentalPolicy": "Environmental",
    }
    return mapping.get(root_element, "OTHER")

@F.udf(returnType=StringType())
def extract_operation(content):
    """Extract operation type (Issue, Renew, Cancel, etc.) from XML."""
    try:
        root = ET.fromstring(content)
        # Common patterns: look for TransactionType, Operation, or ActionCode elements
        for elem in root.iter():
            tag = elem.tag
            if "}" in tag:
                tag = tag.split("}")[1]
            if tag.lower() in ("transactiontype", "operation", "actioncode", "transactionrequesttypecode"):
                return elem.text
        # Fallback: check root element attributes
        for attr in ["TransactionType", "Operation", "Action"]:
            if attr in root.attrib:
                return root.attrib[attr]
        return "UNKNOWN"
    except:
        return None

# ============================================================
# STEP 3: Validated + enriched stream (temporary view)
# ============================================================
@dlt.table(
    name="xml_validated",
    comment="XML files with validation status and extracted metadata",
    temporary=True
)
def xml_validated():
    return (
        dlt.read_stream("raw_xml_binary")
        .withColumn("validation_error", validate_xml(F.col("raw_content")))
        .withColumn("is_valid", F.col("validation_error").isNull())
        .withColumn("root_element", extract_root_element(F.col("raw_content")))
        .withColumn("xml_type", extract_xml_type(F.col("root_element")))
        .withColumn("operation", extract_operation(F.col("raw_content")))
        .withColumn("ingestion_timestamp", F.current_timestamp())
        # _rescued_data: captures metadata about extraction anomalies
        # Populated when xml_type is unrecognized or operation couldn't be extracted
        .withColumn("_rescued_data", F.when(
            (F.col("xml_type") == "OTHER") | 
            (F.col("xml_type") == "UNKNOWN") | 
            (F.col("operation").isNull()) | 
            (F.col("operation") == "UNKNOWN"),
            F.to_json(F.struct(
                F.col("root_element").alias("unmatched_root_element"),
                F.col("xml_type").alias("derived_xml_type"),
                F.col("operation").alias("derived_operation"),
                F.col("file_path").alias("source_file")
            ))
        ).otherwise(F.lit(None).cast("string")))
    )
    
# ============================================================
# STEP 4: RAW Events table (valid XML only)
# ============================================================
@dlt.table(
    name="raw_events",
    comment="RAW ingestion events table - valid XML files with metadata",
    table_properties={
        "quality": "raw",
        "pipelines.autoOptimize.managed": "true"
    }
)
@dlt.expect_or_drop("has_payload", "payload IS NOT NULL")
def raw_events():
    return (
        dlt.read_stream("xml_validated")
        .where("is_valid = true")
        .select(
            F.col("raw_content").alias("payload"),
            F.col("file_path"),
            F.col("ingestion_timestamp"),
            F.col("xml_type"),
            F.col("operation"),
            F.col("root_element"),
            F.col("file_size_bytes"),
            F.col("_rescued_data")
        )
    )

# ============================================================
# STEP 5: Quarantine table (invalid XML tracked)
# ============================================================
@dlt.table(
    name="quarantine_log",
    comment="Log of quarantined files - structurally invalid XML"
)
@dlt.expect_or_drop("has_validation_error", "validation_error IS NOT NULL")
def quarantine_log():
    return (
        dlt.read_stream("xml_validated")
        .where("is_valid = false")
        .select(
            F.col("file_path"),
            F.col("validation_error"),
            F.col("ingestion_timestamp"),
            F.col("file_size_bytes")
        )
    )