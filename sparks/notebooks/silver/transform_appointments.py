from pyspark.sql import SparkSession
from pyspark.sql.functions import col,min as spark_min, max as spark_max
import logging
from datetime import datetime

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

def main():
    spark = SparkSession.builder \
    .appName("ReadFromMinIO") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .config("spark.sql.catalog.mycatalog", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.mycatalog.catalog-impl", "org.apache.iceberg.rest.RESTCatalog") \
    .config("spark.sql.catalog.mycatalog.uri", "http://rest:8181") \
    .getOrCreate()

    try:
        full_path = "s3a://healthcare-raw/appointments/full/*/*.csv"
        incr_path = "s3a://healthcare-raw/appointments/incremental/*/*.csv"

        df_full = spark.read.option("header", "true").csv(full_path)
        df_incr = spark.read.option("header", "true").csv(incr_path)
        df_combined = df_full.unionByName(df_incr, allowMissingColumns=True)

        df_cleaned = df_combined.dropDuplicates(['appointment_id'])

         # Determine date range
        min_date, max_date = df_cleaned.select(
            spark_min("appointment_date"), spark_max("appointment_date")
        ).first()
        min_date = min_date.replace("-", "_")
        max_date = max_date.replace("-", "_")

        # Current time
        current_time = datetime.now().strftime("%H-%M-%S")

        output_file = f"appointments_{min_date}_to_{max_date}_{current_time}.parquet"
        output_path = f"s3a://healthcare-transformed/appointments/{output_file}"

        df_cleaned.write.mode("overwrite").parquet(output_path)
        logger.info(f"HLH - Saved cleaned appointments to {output_path}")

    except  Exception as e:
        logger.error(f"HLH - Error processing appointments: {e}")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
