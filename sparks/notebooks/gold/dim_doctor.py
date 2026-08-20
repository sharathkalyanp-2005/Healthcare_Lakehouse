from pyspark.sql import SparkSession
from pyspark.sql.functions import col
import logging
from datetime import datetime

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

def main():
    spark = SparkSession.builder \
    .appName("dim_doctor") \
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
        doctors = spark.read.parquet("s3a://healthcare-transformed/doctors/*.parquet")
        departments = spark.read.parquet("s3a://healthcare-transformed/departments/*.parquet")

        dim_doctor = doctors.alias("d") \
            .join(departments.alias("dep"), col("d.department_id") == col("dep.department_id"), "left") \
            .select(
                col("d.doctor_id"), col("d.doctor_name"), col("d.specialization"),
                col("dep.department_name"), col("dep.department_head"), col("d.doctor_phone")
            ).dropDuplicates(["doctor_id"])

        current_time = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
        output_path = f"s3a://healthcare-gold/dim_doctor/load_date={current_time}/"
        dim_doctor.write.mode("overwrite").parquet(output_path)
        logger.info(f" dim_doctor saved to {output_path}")

    except Exception as e:
        logger.error(f" Error in dim_doctor: {e}")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
