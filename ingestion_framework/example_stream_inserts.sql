-- Example: Kafka stream source metadata
INSERT INTO your_catalog.your_schema.metadata_sources
VALUES (
  'my_kafka_source',
  'kafka_stream',
  '{"bootstrap.servers":"broker1:9092,broker2:9092","subscribe":"my_topic","checkpointLocation":"s3://my-bucket/checkpoints/my_kafka_source"}',
  'your_catalog.bronze.kafka_messages',
  'event_ts',
  NULL,
  'Kafka topic to bronze table',
  current_timestamp(),
  NULL
);

-- Example: File stream source (new files landing into path)
INSERT INTO your_catalog.your_schema.metadata_sources
VALUES (
  'my_file_stream',
  'file_stream',
  '{"path":"/mnt/landing/events/","format":"json","read_options":{}}',
  'your_catalog.bronze.events',
  'event_ts',
  NULL,
  'File stream for events',
  current_timestamp(),
  NULL
);
