from pyspark.sql import SparkSession
from pyspark.sql.functions import col, countDistinct, count, split, explode
import logging
from datetime import datetime

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

def main():
    spark = SparkSession.builder \
        .appName("fact_patient_visits") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .getOrCreate()

    try:
        appointments = spark.read.parquet("s3a://healthcare-transformed/appointments/*.parquet")
        doctors = spark.read.parquet("s3a://healthcare-transformed/doctors/*.parquet")
        patients = spark.read.parquet("s3a://healthcare-transformed/patients/*.parquet")
        prescriptions = spark.read.parquet("s3a://healthcare-transformed/prescriptions/*.parquet")

        prescriptions = prescriptions.withColumn("medicine", explode(split(col("medicines"), ",")))

        fact_visits = appointments.alias("a") \
            .join(patients.alias("p"), "patient_id", "left") \
            .join(doctors.alias("d"), "doctor_id", "left") \
            .join(prescriptions.alias("r"), ["patient_id", "doctor_id"], "left") \
            .groupBy(
                col("a.patient_id"), col("a.doctor_id"), col("a.appointment_date").alias("date"),
                col("d.specialization"), col("d.department_id")
            ).agg(
                countDistinct("a.appointment_id").alias("diagnosis_count"),
                count("r.medicine").alias("total_medications")
            )

        current_time = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
        output_path = f"s3a://healthcare-gold/fact_patient_visits/load_date={current_time}/"
        fact_visits.write.mode("overwrite").parquet(output_path)
        logger.info(f"✅ fact_patient_visits saved to {output_path}")

    except Exception as e:
        logger.error(f"❌ Error in fact_patient_visits: {e}")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
