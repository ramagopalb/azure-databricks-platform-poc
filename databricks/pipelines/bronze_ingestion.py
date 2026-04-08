"""
Bronze Ingestion Pipeline — Azure Databricks Platform POC

Ingests raw data from ADLS Gen2 into a Bronze Delta table.
Applies schema enforcement, partition management, and bad-record quarantine.

Usage (Databricks job):
  spark-submit bronze_ingestion.py \
    --source_path abfss://raw@<storage>.dfs.core.windows.net/events/ \
    --target_catalog raw \
    --target_schema bronze \
    --target_table events \
    --checkpoint_path abfss://checkpoints@<storage>.dfs.core.windows.net/events/
"""

import argparse
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType,
    TimestampType, MapType, BooleanType
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

# ─────────────────────────────────────────────────────────────────────
# Schema
# ─────────────────────────────────────────────────────────────────────

BRONZE_SCHEMA = StructType([
    StructField("event_id",        StringType(),    nullable=False),
    StructField("event_type",      StringType(),    nullable=True),
    StructField("user_id",         StringType(),    nullable=True),
    StructField("session_id",      StringType(),    nullable=True),
    StructField("event_timestamp", TimestampType(), nullable=False),
    StructField("properties",      MapType(StringType(), StringType()), nullable=True),
    StructField("raw_payload",     StringType(),    nullable=True),
])

# ─────────────────────────────────────────────────────────────────────
# Config
# ─────────────────────────────────────────────────────────────────────

@dataclass
class IngestionConfig:
    source_path:     str
    target_catalog:  str
    target_schema:   str
    target_table:    str
    checkpoint_path: str
    batch_size:      int = 50_000
    quarantine_path: Optional[str] = None

    @property
    def full_table_name(self) -> str:
        return f"{self.target_catalog}.{self.target_schema}.{self.target_table}"

    @property
    def quarantine_table(self) -> str:
        return f"{self.target_catalog}.{self.target_schema}.{self.target_table}_quarantine"

# ─────────────────────────────────────────────────────────────────────
# Pipeline
# ─────────────────────────────────────────────────────────────────────

class BronzeIngestionPipeline:
    """
    Reads raw JSON events from ADLS Gen2 into a Bronze Delta table.

    Design decisions:
    - Schema enforcement at read time — bad records go to quarantine, not dropped silently
    - Partition by ingestion_date (not event_date) — ensures idempotent reloads
    - MERGE instead of INSERT to handle source deduplication at the Bronze layer
    - Checkpoint enables exactly-once semantics with Spark Structured Streaming
    """

    def __init__(self, spark: SparkSession, config: IngestionConfig):
        self.spark = spark
        self.config = config

    def _read_stream(self) -> DataFrame:
        """Read raw JSON from ADLS Gen2 as a streaming source."""
        return (
            self.spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.schemaLocation", self.config.checkpoint_path + "/schema")
            .option("cloudFiles.inferColumnTypes", "false")
            .option("badRecordsPath", self.config.quarantine_path or self.config.checkpoint_path + "/bad_records")
            .schema(BRONZE_SCHEMA)
            .load(self.config.source_path)
        )

    def _add_metadata_columns(self, df: DataFrame) -> DataFrame:
        """Add platform metadata columns to every Bronze record."""
        return df.withColumns({
            "_ingestion_timestamp": F.current_timestamp(),
            "_ingestion_date":      F.current_date(),
            "_source_path":         F.input_file_name(),
            "_pipeline_version":    F.lit("1.0.0"),
            "_is_valid":            F.col("event_id").isNotNull() & F.col("event_timestamp").isNotNull(),
        })

    def _ensure_table_exists(self) -> None:
        """Create the Bronze Delta table if it does not already exist."""
        self.spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {self.config.full_table_name} (
                event_id            STRING        NOT NULL,
                event_type          STRING,
                user_id             STRING,
                session_id          STRING,
                event_timestamp     TIMESTAMP     NOT NULL,
                properties          MAP<STRING, STRING>,
                raw_payload         STRING,
                _ingestion_timestamp TIMESTAMP,
                _ingestion_date     DATE,
                _source_path        STRING,
                _pipeline_version   STRING,
                _is_valid           BOOLEAN
            )
            USING DELTA
            PARTITIONED BY (_ingestion_date)
            TBLPROPERTIES (
                'delta.enableChangeDataFeed'      = 'true',
                'delta.autoOptimize.optimizeWrite' = 'true',
                'delta.autoOptimize.autoCompact'   = 'true',
                'quality'                          = 'bronze',
                'pipeline'                         = 'bronze_ingestion'
            )
        """)
        logger.info("Table %s verified/created", self.config.full_table_name)

    def _upsert_batch(self, batch_df: DataFrame, batch_id: int) -> None:
        """
        Merge micro-batch into the Bronze table.
        MERGE semantics: INSERT new records, UPDATE if event_id already exists.
        This prevents duplicate Bronze records when the source re-delivers events.
        """
        batch_df = self._add_metadata_columns(batch_df)

        # Deduplicate within the batch first (source may emit duplicates in one file)
        batch_df = batch_df.dropDuplicates(["event_id"])

        count = batch_df.count()
        valid = batch_df.filter(F.col("_is_valid")).count()
        logger.info("Batch %d: %d records (%d valid, %d quarantined)",
                    batch_id, count, valid, count - valid)

        batch_df.createOrReplaceTempView("_bronze_batch")

        self.spark.sql(f"""
            MERGE INTO {self.config.full_table_name} AS target
            USING _bronze_batch AS source
            ON target.event_id = source.event_id
            WHEN MATCHED AND source._ingestion_timestamp > target._ingestion_timestamp THEN
                UPDATE SET *
            WHEN NOT MATCHED THEN
                INSERT *
        """)

    def run(self) -> None:
        """Start the streaming ingestion pipeline."""
        self._ensure_table_exists()
        df = self._read_stream()

        query = (
            df.writeStream
            .format("delta")
            .outputMode("update")
            .option("checkpointLocation", self.config.checkpoint_path)
            .foreachBatch(self._upsert_batch)
            .trigger(availableNow=True)  # process all available files, then stop (batch mode)
            .start()
        )

        query.awaitTermination()
        logger.info("Bronze ingestion complete for table %s", self.config.full_table_name)

    def run_optimize(self) -> None:
        """
        Run OPTIMIZE + ZORDER after ingestion to improve query performance.
        Scheduled separately (e.g., nightly) to avoid slowing the ingestion job.
        """
        logger.info("Running OPTIMIZE on %s", self.config.full_table_name)
        self.spark.sql(f"""
            OPTIMIZE {self.config.full_table_name}
            ZORDER BY (event_type, user_id)
        """)

        # Retain 7 days of history; remove files older than 7 days
        self.spark.sql(f"""
            VACUUM {self.config.full_table_name} RETAIN 168 HOURS
        """)
        logger.info("OPTIMIZE + VACUUM complete")


# ─────────────────────────────────────────────────────────────────────
# Entry point
# ─────────────────────────────────────────────────────────────────────

def parse_args() -> IngestionConfig:
    parser = argparse.ArgumentParser(description="Bronze Ingestion Pipeline")
    parser.add_argument("--source_path",     required=True)
    parser.add_argument("--target_catalog",  required=True)
    parser.add_argument("--target_schema",   required=True)
    parser.add_argument("--target_table",    required=True)
    parser.add_argument("--checkpoint_path", required=True)
    parser.add_argument("--quarantine_path", required=False, default=None)
    parser.add_argument("--run_optimize",    action="store_true", default=False)
    args = parser.parse_args()
    return IngestionConfig(
        source_path=args.source_path,
        target_catalog=args.target_catalog,
        target_schema=args.target_schema,
        target_table=args.target_table,
        checkpoint_path=args.checkpoint_path,
        quarantine_path=args.quarantine_path,
    ), args.run_optimize


if __name__ == "__main__":
    config, run_optimize = parse_args()

    spark = (
        SparkSession.builder
        .appName(f"bronze-ingestion-{config.target_table}")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")

    pipeline = BronzeIngestionPipeline(spark, config)
    pipeline.run()

    if run_optimize:
        pipeline.run_optimize()
