"""Airflow DAG: Healthcare data analytics pipeline
- Sensor for new raw data on S3
- Trigger AWS Glue job (clean & transform)
- Run data quality checks (PythonOperator)
- COPY files to Redshift using RedshiftDataOperator
- Notify on success/failure
"""
from __future__ import annotations

from airflow import DAG
from airflow.providers.amazon.aws.sensors.s3_prefix import S3PrefixSensor
from airflow.providers.amazon.aws.operators.glue import AwsGlueJobOperator
from airflow.providers.amazon.aws.operators.redshift_data import RedshiftDataOperator
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule
from datetime import datetime, timedelta
import logging
import boto3
import os

# DAG settings
DEFAULT_ARGS = {
    'owner': 'data-eng',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
}

DAG_ID = 'healthcare_pipeline'
S3_CONN_ID = 'aws_default'  # Airflow connection with AWS creds
S3_BUCKET = os.getenv('HEALTHCARE_BUCKET', 'your-bucket')
RAW_PREFIX = 'raw/healthcare/'
CURATED_PREFIX = 'curated/healthcare/'
GLUE_JOB_NAME = os.getenv('GLUE_JOB_NAME', 'healthcare-glue-job')
REDSHIFT_WORKGROUP = os.getenv('REDSHIFT_WORKGROUP', '')
REDSHIFT_DATABASE = os.getenv('REDSHIFT_DATABASE', 'analytics_db')
REDSHIFT_CLUSTER = os.getenv('REDSHIFT_CLUSTER', '')
REDSHIFT_SECRET_ARN = os.getenv('REDSHIFT_SECRET_ARN', '')

def _run_pandas_quality_checks(**context):
    """Sample function that reads a small sample file from S3 and runs pandas checks.
    In production you might use awswrangler or download from S3 using boto3.
    """
    import pandas as pd
    import io
    import boto3

    s3 = boto3.client('s3')
    sample_key = context['templates_dict'].get('sample_key')

    if not sample_key:
        raise ValueError('No sample_key provided for quality check')

    logging.info('Downloading sample from s3://%s/%s', S3_BUCKET, sample_key)
    obj = s3.get_object(Bucket=S3_BUCKET, Key=sample_key)
    data = obj['Body'].read()
    df = pd.read_parquet(io.BytesIO(data)) if sample_key.endswith('.parquet') else pd.read_csv(io.BytesIO(data))

    # simple checks
    null_patient = int(df['patient_id'].isnull().sum())
    negative_claims = int((df['claim_amount'] < 0).sum()) if 'claim_amount' in df.columns else 0
    row_count = len(df)

    logging.info('Quality checks: rows=%s null_patient=%s negative_claims=%s', row_count, null_patient, negative_claims)

    if null_patient > 0:
        raise ValueError(f'Quality check failed: {null_patient} null patient_id')
    if negative_claims > 0:
        raise ValueError(f'Quality check failed: {negative_claims} negative claim_amount')

    return {'row_count': row_count, 'null_patient': null_patient, 'negative_claims': negative_claims}


with DAG(
    DAG_ID,
    default_args=DEFAULT_ARGS,
    description='Healthcare data analytics pipeline',
    start_date=datetime(2025, 4, 1),
    schedule_interval='@daily',
    catchup=False,
    max_active_runs=1,
) as dag:

    start = EmptyOperator(task_id='start')

    wait_for_raw = S3PrefixSensor(
        task_id='wait_for_raw',
        bucket_name=S3_BUCKET,
        prefix=RAW_PREFIX,
        aws_conn_id=S3_CONN_ID,
        poke_interval=60,
        timeout=60 * 60 * 2,  # 2 hours
    )

    glue_clean = AwsGlueJobOperator(
        task_id='glue_clean_transform',
        job_name=GLUE_JOB_NAME,
        script_location=f's3://{S3_BUCKET}/glue-scripts/glue_clean_transform.py',
        iam_role_name='GlueServiceRole',
        aws_conn_id=S3_CONN_ID,
    )

    # sample_key could be generated via a preceding task; here we assume a fixed sample path
    sample_key = f"{CURATED_PREFIX}sample/sample_claims.parquet"

    quality_check = PythonOperator(
        task_id='pandas_quality_check',
        python_callable=_run_pandas_quality_checks,
        templates_dict={'sample_key': sample_key},
        provide_context=True,
    )

    copy_to_redshift_sql = (
        "BEGIN;\n"
        "-- Example COPY command (adjust IAM role / credentials)\n"
        "COPY analytics_schema.healthcare_aggregated FROM 's3://{bucket}/{prefix}' IAM_ROLE 'arn:aws:iam::123456789012:role/RedshiftCopyRole' FORMAT AS PARQUET;\n"
        "END;"
    ).format(bucket=S3_BUCKET, prefix=CURATED_PREFIX)

    load_redshift = RedshiftDataOperator(
        task_id='load_redshift',
        aws_conn_id=S3_CONN_ID,
        cluster_identifier=REDSHIFT_CLUSTER or None,
        database=REDSHIFT_DATABASE,
        sql=copy_to_redshift_sql,
        secret_arn=REDSHIFT_SECRET_ARN or None,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    success = EmptyOperator(task_id='success', trigger_rule=TriggerRule.ALL_SUCCESS)
    failure = EmptyOperator(task_id='failure', trigger_rule=TriggerRule.ONE_FAILED)

    # DAG ordering
    start >> wait_for_raw >> glue_clean >> quality_check >> load_redshift >> success
    # failure path
    glue_clean >> failure
    quality_check >> failure
    load_redshift >> failure
