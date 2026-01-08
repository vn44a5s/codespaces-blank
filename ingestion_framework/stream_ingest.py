import argparse
import json
from pyspark.sql import SparkSession, functions as F


def load_source_row(spark, metadata_table: str, source_id: str):
    df = spark.table(metadata_table).filter(F.col("source_id") == source_id)
    rows = df.collect()
    if not rows:
        raise ValueError(f"source_id {source_id} not found in {metadata_table}")
    return rows[0].asDict()


def update_checkpoint(spark, metadata_table: str, source_id: str, new_checkpoint: str):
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


def make_sink(target_table: str, metadata_table: str, source_id: str, incremental_column: str, spark):
    def foreach_batch(batch_df, batch_id):
        if batch_df.rdd.isEmpty():
            return
        batch_df.write.format("delta").option("mergeSchema", "true").mode("append").saveAsTable(target_table)
        if incremental_column and incremental_column in batch_df.columns:
            max_val = batch_df.select(F.max(F.col(incremental_column))).collect()[0][0]
            if max_val is not None:
                update_checkpoint(spark, metadata_table, source_id, str(max_val))

    return foreach_batch


def run_stream(spark, metadata_table: str, source_id: str, trigger_processing_time: str = None):
    from connectors import read_kafka_stream, read_file_stream

    src = load_source_row(spark, metadata_table, source_id)
    src_type = src.get("source_type")
    options = src.get("options") or "{}"
    options = json.loads(options) if isinstance(options, str) else options
    target_table = src.get("target_table")
    incremental_column = src.get("incremental_column")

    checkpoint_location = options.get("checkpointLocation") or f"/tmp/stream_checkpoints/{source_id}"

    if src_type == "kafka_stream":
        df = read_kafka_stream(spark, json.dumps(options))
    elif src_type == "file_stream":
        df = read_file_stream(spark, json.dumps(options))
    else:
        raise NotImplementedError(f"Stream source type {src_type} not supported")

    sink_fn = make_sink(target_table, metadata_table, source_id, incremental_column, spark)

    writer = df.writeStream.foreachBatch(sink_fn).option("checkpointLocation", checkpoint_location).outputMode("append")
    if trigger_processing_time:
        writer = writer.trigger(processingTime=trigger_processing_time)
    q = writer.start()
    print(f"Started streaming for {source_id}; checkpoint at {checkpoint_location}")
    q.awaitTermination()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--metadata-table", required=True)
    parser.add_argument("--source-id", required=True)
    parser.add_argument("--trigger", required=False, help="Trigger interval, e.g. 30 seconds or 1 minute")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("bronze-stream-ingest").getOrCreate()
    run_stream(spark, args.metadata_table, args.source_id, args.trigger)
    spark.stop()
