# Deployment Notes (Project 1)

- Create Airflow connection `aws_default` or use instance profile.
- Create Glue job `healthcare-glue-job` with script `glue_jobs/glue_clean_transform.py`.
- Create S3 buckets and update HEALTHCARE_BUCKET environment variable accordingly.
- Create IAM roles: GlueServiceRole (Glue), RedshiftCopyRole (Redshift COPY).
- Store Redshift credentials in AWS Secrets Manager and set REDSHIFT_SECRET_ARN.
- Ensure KMS keys for S3 and Redshift are configured for encryption at rest.
