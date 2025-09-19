# Healthcare Data Analytics Pipeline

Production-ready scaffold for a healthcare data analytics pipeline:
- Airflow DAG (S3 sensor -> Glue job -> Data Quality -> Redshift)
- Glue job template (PySpark)
- Data quality module (Pandas)
- Unit tests (pytest)
- CI workflow (GitHub Actions)

**Adjust** connection IDs, S3 paths, Glue job names and Redshift SQL to match your environment.
