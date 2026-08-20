from pyspark.sql import SparkSession
from pyspark.sql.functions import col, year, month, dayofmonth, weekofyear, date_format
import logging
from datetime import datetime

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

def main():
    spark = SparkSession.builder \
    .appName("dim_date") \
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
        appointments = spark.read.parquet("s3a://healthcare-transformed/appointments/*.parquet")

        dim_date = appointments.select(col("appointment_date").alias("date")) \
            .dropna() \
            .dropDuplicates() \
            .withColumn("year", year(col("date"))) \
            .withColumn("month", month(col("date"))) \
            .withColumn("day", dayofmonth(col("date"))) \
            .withColumn("week", weekofyear(col("date"))) \
            .withColumn("month_name", date_format(col("date"), "MMMM")) \
            .withColumn("day_name", date_format(col("date"), "EEEE"))

        current_time = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
        output_path = f"s3a://healthcare-gold/dim_date/load_date={current_time}/"
        dim_date.write.mode("overwrite").parquet(output_path)
        logger.info(f"✅ dim_date saved to {output_path}")

    except Exception as e:
        logger.error(f"❌ Error in dim_date: {e}")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
