from pyspark.sql import SparkSession
from pyspark.sql.functions import lit
import logging
from datetime import datetime

# Setup logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

def main():
    spark = SparkSession.builder \
        .appName("dim_patient") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .getOrCreate()

    try:
        # Load patients data from silver layer
        df_patients = spark.read.parquet("s3a://healthcare-transformed/patients/*.parquet")

        # Add default columns if missing
        default_columns = {
            "gender": "Unknown",
            "dob": "1900-01-01",
            "blood_group": "NA",
            "address": "Unknown"
        }

        for col_name, default_value in default_columns.items():
            if col_name not in df_patients.columns:
                df_patients = df_patients.withColumn(col_name, lit(default_value))

        # Select columns safely
        dim_patient = df_patients.select(
            "patient_id", 
            "patient_name", 
            "gender", 
            "dob", 
            "blood_group", 
            "patient_phone", 
            "address"
        ).dropDuplicates(["patient_id"])

        # Generate dynamic output path with timestamp
        current_time = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
        output_path = f"s3a://healthcare-gold/dim_patient/load_date={current_time}/"

        # Write to gold layer
        dim_patient.write.mode("overwrite").parquet(output_path)
        logger.info(f" dim_patient saved to {output_path}")

    except Exception as e:
        logger.error(f" Error in dim_patient: {e}")

    finally:
        spark.stop()

if __name__ == "__main__":
    main()
