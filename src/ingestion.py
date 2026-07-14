import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructType, StructField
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
# STEP 2: Single-pass XML parsing UDF
# Parses each file ONCE and returns all metadata in a struct.
# Previous version parsed each file 4 times (once per UDF).
# ============================================================
_XML_TYPE_MAPPING = {
    "PersonalAutoPolicy": "PersonalAuto",
    "PersonalAuto": "PersonalAuto",
    "CommercialPolicy": "Commercial",
    "Commercial": "Commercial",
    "AccidentAndHealth": "AccidentAndHealth",
    "AccidentAndHealthPolicy": "AccidentAndHealth",
    "AccidentHealth": "AccidentAndHealth",
    "EnvironmentalPackage": "Environmental",
    "EnvironmentalPackagePolicy": "Environmental",
    "EnvironmentalPolicy": "Environmental",
}

_OPERATION_TAGS = {"transactiontype", "operation", "actioncode", "transactionrequesttypecode"}
_OPERATION_ATTRS = ["TransactionType", "Operation", "Action"]

_metadata_schema = StructType([
    StructField("validation_error", StringType()),
    StructField("root_element", StringType()),
    StructField("xml_type", StringType()),
    StructField("operation", StringType()),
])

@F.udf(returnType=_metadata_schema)
def parse_xml_metadata(content):
    """Single-pass XML parsing: validate + extract all metadata at once.

    Returns a struct with:
      - validation_error: None if valid, error message if malformed
      - root_element: root tag name (namespace stripped)
      - xml_type: mapped insurance type category
      - operation: transaction type (Issue, Renew, Cancel, etc.)
    """
    if content is None:
        return ("NULL_CONTENT", None, "UNKNOWN", None)

    # Attempt to parse
    try:
        root = ET.fromstring(content)
    except ET.ParseError as e:
        return (str(e), None, "UNKNOWN", None)
    except Exception as e:
        return (f"UNEXPECTED_ERROR: {str(e)}", None, "UNKNOWN", None)

    # Extract root element (strip namespace)
    tag = root.tag
    if "}" in tag:
        tag = tag.split("}")[1]

    # Map to xml_type
    xml_type = _XML_TYPE_MAPPING.get(tag, "OTHER")

    # Extract operation
    operation = "UNKNOWN"
    for elem in root.iter():
        elem_tag = elem.tag
        if "}" in elem_tag:
            elem_tag = elem_tag.split("}")[1]
        if elem_tag.lower() in _OPERATION_TAGS:
            operation = elem.text
            break
    if operation == "UNKNOWN":
        for attr in _OPERATION_ATTRS:
            if attr in root.attrib:
                operation = root.attrib[attr]
                break

    return (None, tag, xml_type, operation)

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
        # Single UDF call extracts all metadata at once
        .withColumn("_meta", parse_xml_metadata(F.col("raw_content")))
        .withColumn("validation_error", F.col("_meta.validation_error"))
        .withColumn("is_valid", F.col("validation_error").isNull())
        .withColumn("root_element", F.col("_meta.root_element"))
        .withColumn("xml_type", F.col("_meta.xml_type"))
        .withColumn("operation", F.col("_meta.operation"))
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
        .drop("_meta")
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
