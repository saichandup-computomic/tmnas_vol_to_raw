# MAGIC %md
# MAGIC # XML Quarantine File Mover
# MAGIC Reads quarantine_log and physically copies invalid files to quarantine volume.

import dlt
from pyspark.sql import functions as F

quarantine_path = spark.conf.get("quarantine_volume_path", "/Volumes/tpcdi/tmnas_dev_test/tmnas_dev/quarantine")

# This is a downstream materialized view that can be used to trigger
# file movement via a separate job or the foreachBatch pattern.
@dlt.table(
    name="quarantine_files_to_move",
    comment="Files pending quarantine - use this to trigger file copy operations"
)
def quarantine_files_to_move():
    """Identifies files that need to be moved to quarantine volume."""
    return (
        spark.read.table("LIVE.quarantine_log")
        .select(
            "file_path",
            "validation_error",
            "ingestion_timestamp",
            F.lit(quarantine_path).alias("quarantine_destination")
        )
    )