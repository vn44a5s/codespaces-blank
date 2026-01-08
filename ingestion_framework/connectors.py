from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
import json


def _parse_options(options_str: str) -> dict:
    try:
        return json.loads(options_str) if options_str else {}
    except Exception:
        return {}


def read_file_source(spark, options_str: str, last_checkpoint: str, incremental_column: str) -> DataFrame:
    opts = _parse_options(options_str)
    path = opts.get("path")
    fmt = opts.get("format", "parquet")
    read_opts = opts.get("read_options", {})
    df = spark.read.format(fmt).options(**read_opts).load(path)
    if last_checkpoint and incremental_column:
        df = df.filter(F.col(incremental_column) > F.lit(last_checkpoint))
    return df


def read_jdbc_source(spark, options_str: str, last_checkpoint: str, incremental_column: str) -> DataFrame:
    opts = _parse_options(options_str)
    url = opts.get("url")
    table = opts.get("table")
    properties = opts.get("properties", {})
    if last_checkpoint and incremental_column:
        # Push down predicate via subquery
        dbtable = f"(SELECT * FROM {table} WHERE {incremental_column} > '{last_checkpoint}') AS t"
    else:
        dbtable = table
    df = spark.read.format("jdbc").option("url", url).option("dbtable", dbtable)
    for k, v in properties.items():
        df = df.option(k, v)
    return df.load()


def read_api_source(spark, options_str: str, last_checkpoint: str, incremental_column: str) -> DataFrame:
    # Placeholder: implement fetching via requests, transform into Spark DataFrame
    raise NotImplementedError("API connector not implemented. Extend read_api_source to call REST and return a DataFrame.")


def read_kafka_source(spark, options_str: str, last_checkpoint: str, incremental_column: str) -> DataFrame:
    # Placeholder for structured streaming or batch reads using Kafka offsets
    raise NotImplementedError("Kafka connector not implemented. Use spark.read.format('kafka') or structured streaming.")


def read_kafka_stream(spark, options_str: str):
    opts = _parse_options(options_str)
    kafka_opts = {}
    # map kafka specific options
    for k in ["kafka.bootstrap.servers", "subscribe", "subscribePattern", "startingOffsets", "endingOffsets", "kafka.sasl.mechanism"]:
        if k in opts:
            kafka_opts[k] = opts[k]
    # allow shorthand keys
    if "bootstrap.servers" in opts:
        kafka_opts["kafka.bootstrap.servers"] = opts["bootstrap.servers"]
    fmt = "kafka"
    df = spark.readStream.format(fmt).options(**kafka_opts).load()
    # Expose common columns for bronze: topic, partition, offset, timestamp, value as string
    df_out = df.selectExpr("topic", "partition", "offset", "timestamp", "CAST(value AS STRING) as value")
    return df_out


def read_file_stream(spark, options_str: str):
    opts = _parse_options(options_str)
    path = opts.get("path")
    fmt = opts.get("format", "parquet")
    read_opts = opts.get("read_options", {})
    reader = spark.readStream.format(fmt).options(**read_opts)
    df = reader.load(path)
    return df
