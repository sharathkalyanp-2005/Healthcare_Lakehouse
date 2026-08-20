from pyspark.sql import SparkSession
from pyspark.sql.functions import lit
import logging
from datetime import datetime

# Configure logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

def main():
    spark = SparkSession.builder \
        .appName("dim_hospital") \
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
        # Read hospitals data
        df_hospitals = spark.read.parquet("s3a://healthcare-transformed/hospitals/*.parquet")

        # Add 'capacity' column with default 0 if it does not exist
        if 'capacity' not in df_hospitals.columns:
            df_hospitals = df_hospitals.withColumn("capacity", lit(0))

        # Select relevant columns and remove duplicates
        dim_hospital = df_hospitals.select(
            "hospital_id", "hospital_name", "hospital_location", "hospital_phone", "capacity"
        ).dropDuplicates(["hospital_id"])

        # Write to S3 Gold layer
        current_time = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
        output_path = f"s3a://healthcare-gold/dim_hospital/load_date={current_time}/"
        dim_hospital.write.mode("overwrite").parquet(output_path)
        logger.info(f" dim_hospital saved to {output_path}")

    except Exception as e:
        logger.error(f" Error in dim_hospital: {e}")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
