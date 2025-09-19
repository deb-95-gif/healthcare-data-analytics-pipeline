from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.job import Job
from pyspark.sql.functions import col, to_date
import sys

args = getResolvedOptions(sys.argv, ['JOB_NAME', 'INPUT_PATH', 'OUTPUT_PATH'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

input_path = args['INPUT_PATH']
output_path = args['OUTPUT_PATH']

df = spark.read.option('header', True).parquet(input_path)

df_clean = (
    df.dropna(subset=['patient_id'])
      .withColumn('event_date', to_date(col('event_date'), 'yyyy-MM-dd'))
      .withColumn('claim_amount', col('claim_amount').cast('double'))
)

df_clean = df_clean.withColumn('event_year', df_clean['event_date'].substr(1,4)).withColumn('event_month', df_clean['event_date'].substr(6,2))

(df_clean
  .repartition(10)
  .write
  .mode('overwrite')
  .partitionBy('event_year', 'event_month')
  .parquet(output_path)
)

job.commit()
