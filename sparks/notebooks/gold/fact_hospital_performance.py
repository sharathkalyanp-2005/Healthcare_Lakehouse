from pyspark.sql import SparkSession
from pyspark.sql.functions import countDistinct, col
import logging
from datetime import datetime

# Logging setup
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

def main():
    spark = SparkSession.builder \
        .appName("fact_hospital_performance") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .getOrCreate()

    try:
        # ✅ Read from Silver (transformed) layer
        appointments = spark.read.parquet("s3a://healthcare-transformed/appointments/*.parquet")
        doctors = spark.read.parquet("s3a://healthcare-transformed/doctors/*.parquet")
        hospitals = spark.read.parquet("s3a://healthcare-transformed/hospitals/*.parquet")

        logger.info("✅ Successfully loaded input datasets")

        # Some transformed data might not have hospital_id in appointments
        if "hospital_id" not in appointments.columns:
            logger.warning("⚠️ 'hospital_id' not found in appointments. Aggregating by department only.")
            joined_df = appointments.alias("a") \
                .join(doctors.alias("d"), "doctor_id", "left")
        else:
            joined_df = appointments.alias("a") \
                .join(doctors.alias("d"), "doctor_id", "left") \
                .join(hospitals.alias("h"), col("a.hospital_id") == col("h.hospital_id"), "left")

        #  Compute core hospital/department-level metrics
        fact_hospital_perf = (
            joined_df.groupBy("d.department_id")
            .agg(
                countDistinct("a.appointment_id").alias("total_visits"),
                countDistinct("a.doctor_id").alias("unique_doctors")
            )
            .withColumn("avg_appointments_per_doctor", col("total_visits") / col("unique_doctors"))
        )

        #  Save to Gold layer
        current_time = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
        output_path = f"s3a://healthcare-gold/fact_hospital_performance/load_date={current_time}/"
        fact_hospital_perf.write.mode("overwrite").parquet(output_path)

        logger.info(f" fact_hospital_performance successfully saved to {output_path}")

    except Exception as e:
        logger.error(f" Error in fact_hospital_performance: {e}", exc_info=True)

    finally:
        spark.stop()
        logger.info(" Spark session stopped.")

if __name__ == "__main__":
    main()
