# Metadata-driven Bronze Ingestion Framework

Lightweight PySpark-based framework to ingest data incrementally from multiple source types into Unity Catalog (Delta) bronze tables. The framework stores source metadata in a Unity Catalog-managed Delta table and updates checkpoints after each run.

Quick start

1. Install dependencies (on Databricks, install libraries instead):

```bash
pip install -r requirements.txt
```

2. Initialize metadata table (run on a Spark cluster with access to Unity Catalog):

```bash
python metadata_init.py --metadata-table your_catalog.your_schema.metadata_sources
```

3. Add a source row into the `metadata_sources` table (see `example_metadata_inserts.sql`).

4. Run ingestion for a source id:

```bash
python ingest.py --metadata-table your_catalog.your_schema.metadata_sources --source-id my_source_01
```

Notes

- This repository provides connectors for file-based sources (S3/ADLS/local) and JDBC. API/Kafka connectors are provided as placeholders to extend.
- The framework expects each source to declare an `incremental_column` (timestamp or numeric) to determine new rows.
- On Databricks use a cluster with appropriate Unity Catalog permissions and Delta Lake enabled.
