from pyspark.sql import SparkSession


def create_metadata_table(spark: SparkSession, metadata_table: str):
    # metadata_table = catalog.schema.metadata_sources
    sql = f"""
    CREATE TABLE IF NOT EXISTS {metadata_table} (
      source_id STRING,
      source_type STRING,
      options STRING,
      target_table STRING,
      incremental_column STRING,
      last_checkpoint STRING,
      description STRING,
      created_at TIMESTAMP,
      last_run TIMESTAMP
    ) USING DELTA
    """
    spark.sql(sql)
    print(f"Ensured metadata table exists: {metadata_table}")


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--metadata-table", required=True, help="Unity Catalog metadata table (catalog.schema.table)")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("metadata-init").getOrCreate()
    create_metadata_table(spark, args.metadata_table)
    spark.stop()
