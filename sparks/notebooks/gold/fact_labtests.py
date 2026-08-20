from pyspark.sql import SparkSession
from pyspark.sql.functions import countDistinct, col
import logging
from datetime import datetime

# Configure logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

def main():
    # Initialize Spark session
    spark = SparkSession.builder \
        .appName("fact_labtests") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .getOrCreate()

    try:
        # Load datasets from Silver layer
        labtests = spark.read.parquet("s3a://healthcare-transformed/lab_tests/*.parquet")
        patients = spark.read.parquet("s3a://healthcare-transformed/patients/*.parquet")
        doctors = spark.read.parquet("s3a://healthcare-transformed/doctors/*.parquet")

        logger.info("✅ Successfully loaded lab_tests, patients, and doctors data")

        # Join labtests with patients and doctors
        joined_df = (
            labtests.alias("l")
            .join(patients.alias("p"), col("l.patient_id") == col("p.patient_id"), "left")
            .join(doctors.alias("d"), col("l.doctor_id") == col("d.doctor_id"), "left")
        )

        logger.info("✅ Successfully joined datasets")

        # Aggregate labtests data
        fact_labtests = (
            joined_df.groupBy("l.patient_id", "l.doctor_id", "l.test_date", "l.test_name")
            .agg(
                countDistinct(col("l.test_id")).alias("num_tests")
            )
        )

        # Save results to Gold layer with timestamp
        current_time = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
        output_path = f"s3a://healthcare-gold/fact_labtests/load_date={current_time}/"
        fact_labtests.write.mode("overwrite").parquet(output_path)

        logger.info(f"fact_labtests successfully saved to {output_path}")

    except Exception as e:
        logger.error(f" Error in fact_labtests: {e}", exc_info=True)

    finally:
        spark.stop()
        logger.info("Spark session stopped.")

if __name__ == "__main__":
    main()
