from pyspark.sql import SparkSession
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
        full_path = "s3a://healthcare-raw/departments/full/*/*.csv"
        incr_path = "s3a://healthcare-raw/departments/incremental/*/*.csv"

        df_full = spark.read.option("header", "true").csv(full_path)
        df_incr = spark.read.option("header", "true").csv(incr_path)
        df_combined = df_full.unionByName(df_incr, allowMissingColumns=True)

        df_cleaned = df_combined.dropDuplicates(['department_id'])

        min_date, max_date = df_cleaned.selectExpr(
            "min(created_at)", "max(created_at)"
        ).first()
        min_date = min_date.split(" ")[0].replace("-", "_")
        max_date = max_date.split(" ")[0].replace("-", "_")
        current_time = datetime.now().strftime("%H-%M-%S")

        output_file = f"departments_{min_date}_to_{max_date}_{current_time}.parquet"
        output_path = f"s3a://healthcare-transformed/departments/{output_file}"

        df_cleaned.write.mode("overwrite").parquet(output_path)
        logger.info(f"✅ Saved cleaned departments to {output_path}")
    except Exception as e:
        logger.error(f"❌ Error processing departments: {e}")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
