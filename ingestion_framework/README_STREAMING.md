# Streaming: Structured Streaming Usage

This file documents structured streaming usage for the ingestion framework.

1. Create a metadata row for a streaming source (see `example_stream_inserts.sql`).

2. Run the stream on a Spark cluster (Databricks recommended):

```bash
python ingestion_framework/stream_ingest.py --metadata-table your_catalog.your_schema.metadata_sources --source-id my_kafka_source --trigger "30 seconds"
```

Notes:
- Use `checkpointLocation` in the metadata `options` for durable streaming checkpoints, pointing to cloud storage accessible by the cluster.
- `stream_ingest.py` uses `foreachBatch` to append micro-batches to Delta tables and to update `last_checkpoint` in the metadata table.
