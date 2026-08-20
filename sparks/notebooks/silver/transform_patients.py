from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, min as spark_min, max as spark_max, coalesce, lit
from pyspark.sql.types import StructType, StructField, StringType
from datetime import datetime
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)

def create_spark_session() -> SparkSession:
    return SparkSession.builder \
        .appName("TransformPatients") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .config("spark.sql.catalog.mycatalog", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.mycatalog.catalog-impl", "org.apache.iceberg.rest.RESTCatalog") \
        .config("spark.sql.catalog.mycatalog.uri", "http://rest:8181") \
        .getOrCreate()

def load_patient_data(spark: SparkSession, full_path: str, incr_path: str) -> DataFrame:
    schema = StructType([
        StructField("patient_id", StringType(), True),
        StructField("name", StringType(), True),
        StructField("phone", StringType(), True),
        StructField("last_appointment", StringType(), True)
    ])

    df_full = spark.read.option("header", "true").schema(schema).csv(full_path)
    df_incr = spark.read.option("header", "true").schema(schema).csv(incr_path)
    logger.info(f"Loaded {df_full.count()} full records and {df_incr.count()} incremental records")
    return df_full.unionByName(df_incr, allowMissingColumns=True)

def clean_patient_data(df: DataFrame) -> DataFrame:
    df_cleaned = df.dropDuplicates(['patient_id']) \
                   .withColumnRenamed("name", "patient_name") \
                   .withColumnRenamed("phone", "patient_phone") \
                   .withColumn("last_appointment", coalesce(col("last_appointment"), lit("1970-01-01 00:00:00")))
    logger.info(f"Data cleaned: {df_cleaned.count()} unique patient records")
    return df_cleaned

def generate_output_path(df: DataFrame) -> str:
    min_date, max_date = df.select(
        spark_min("last_appointment"), spark_max("last_appointment")
    ).first()
    
    min_date_str = min_date.split(" ")[0].replace("-", "_")
    max_date_str = max_date.split(" ")[0].replace("-", "_")
    current_time = datetime.now().strftime("%H-%M-%S")
    
    file_name = f"patients_{min_date_str}_to_{max_date_str}_{current_time}.parquet"
    return f"s3a://healthcare-transformed/patients/{file_name}"

def main():
    spark = create_spark_session()
    try:
        full_path = "s3a://healthcare-raw/patients/full/*/*.csv"
        incr_path = "s3a://healthcare-raw/patients/incremental/*/*.csv"

        df_combined = load_patient_data(spark, full_path, incr_path)
        df_cleaned = clean_patient_data(df_combined)
        output_path = generate_output_path(df_cleaned)

        df_cleaned.write.mode("overwrite").parquet(output_path)
        logger.info(f"✅ Successfully saved cleaned patients to {output_path}")

    except Exception as e:
        logger.error(f"❌ Error processing patients: {e}", exc_info=True)
    finally:
        spark.stop()
        logger.info("Spark session stopped")

if __name__ == "__main__":
    main()
