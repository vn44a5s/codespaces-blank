import argparse
import json
from pyspark.sql import SparkSession, functions as F


def load_source_row(spark, metadata_table: str, source_id: str):
    df = spark.table(metadata_table).filter(F.col("source_id") == source_id)
    rows = df.collect()
    if not rows:
        raise ValueError(f"source_id {source_id} not found in {metadata_table}")
    row = rows[0].asDict()
    return row


def update_checkpoint(spark, metadata_table: str, source_id: str, new_checkpoint: str):
    # Merge to update last_checkpoint and last_run
    spark.sql(f"CREATE OR REPLACE TEMP VIEW _new_checkpoint AS SELECT '{source_id}' AS source_id, '{new_checkpoint}' AS last_checkpoint, current_timestamp() AS last_run")
    merge_sql = f"""
    MERGE INTO {metadata_table} m
    USING _new_checkpoint s
      ON m.source_id = s.source_id
    WHEN MATCHED THEN
      UPDATE SET m.last_checkpoint = s.last_checkpoint, m.last_run = s.last_run
    WHEN NOT MATCHED THEN
      INSERT (source_id, last_checkpoint, last_run) VALUES (s.source_id, s.last_checkpoint, s.last_run)
    """
    spark.sql(merge_sql)


def ingest_for_source(spark, metadata_table: str, source_id: str):
    from connectors import read_file_source, read_jdbc_source

    src = load_source_row(spark, metadata_table, source_id)
    src_type = src.get("source_type")
    options = src.get("options") or "{}"
    target_table = src.get("target_table")
    incremental_column = src.get("incremental_column")
    last_checkpoint = src.get("last_checkpoint")

    if src_type == "file":
        df = read_file_source(spark, options, last_checkpoint, incremental_column)
    elif src_type == "jdbc":
        df = read_jdbc_source(spark, options, last_checkpoint, incremental_column)
    else:
        raise NotImplementedError(f"Source type {src_type} not supported by this script")

    if df.rdd.isEmpty():
        print("No new rows to ingest")
        return

    # Write into Unity Catalog target table (managed Delta)
    (df.write.format("delta").option("mergeSchema", "true").mode("append").saveAsTable(target_table))
    print(f"Appended {df.count()} rows to {target_table}")

    # compute new checkpoint
    if incremental_column:
        max_val = df.select(F.max(F.col(incremental_column))).collect()[0][0]
        if max_val is not None:
            update_checkpoint(spark, metadata_table, source_id, str(max_val))
            print(f"Updated checkpoint for {source_id} -> {max_val}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--metadata-table", required=True, help="catalog.schema.metadata_table")
    parser.add_argument("--source-id", required=True, help="source id to ingest")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("bronze-ingest").getOrCreate()
    ingest_for_source(spark, args.metadata_table, args.source_id)
    spark.stop()
