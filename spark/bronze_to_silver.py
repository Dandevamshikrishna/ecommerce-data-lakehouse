from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import argparse

def create_spark_session():
    spark = SparkSession.builder \
        .appName("Bronze to Silver - Ecommerce") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.iceberg.type", "hadoop") \
        .config("spark.sql.catalog.iceberg.warehouse", "s3a://iceberg/warehouse") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .getOrCreate()
    
    return spark

def transform_orders(spark, file_path):
    # Read raw JSON from bronze
    bronze_path = f"s3a://bronze/{file_path}"
    print(f"Reading from: {bronze_path}")
    
    df = spark.read.json(bronze_path)
    
    # Extract nested data structure
    orders_df = df.select(explode(col("data")).alias("order"))
    
    # Flatten order structure
    flattened_df = orders_df.select(
        col("order.order_id").cast("int"),
        col("order.customer_id").cast("int"),
        col("order.customer_name"),
        col("order.customer_email"),
        to_timestamp(col("order.order_date")).alias("order_date"),
        col("order.order_status"),
        col("order.payment_method"),
        col("order.shipping_address.street").alias("shipping_street"),
        col("order.shipping_address.city").alias("shipping_city"),
        col("order.shipping_address.state").alias("shipping_state"),
        col("order.shipping_address.zip_code").alias("shipping_zip"),
        col("order.shipping_address.country").alias("shipping_country"),
        col("order.items"),
        col("order.total_amount").cast("decimal(10,2)"),
        to_timestamp(col("order.created_at")).alias("created_at"),
        to_timestamp(col("order.updated_at")).alias("updated_at")
    )
    
    # Add processing metadata
    processed_df = flattened_df.withColumn("processed_at", current_timestamp()) \
                                .withColumn("data_quality_score", lit(1.0))
    
    # Data quality checks
    processed_df = processed_df.filter(col("order_id").isNotNull()) \
                               .filter(col("total_amount") >= 0)
    
    return processed_df

def write_to_iceberg(df, spark):
    # Create database if not exists
    spark.sql("CREATE DATABASE IF NOT EXISTS iceberg.ecommerce")
    
    # Write to Iceberg table with partitioning
    df.writeTo("iceberg.ecommerce.orders_silver") \
      .using("iceberg") \
      .partitionedBy(month("order_date")) \
      .createOrReplace()
    
    print(f"Written {df.count()} records to iceberg.ecommerce.orders_silver")
    
    # Also explode order items into separate table
    items_df = df.select(
        col("order_id"),
        col("order_date"),
        explode(col("items")).alias("item")
    ).select(
        col("order_id"),
        col("order_date"),
        col("item.product_id").cast("int"),
        col("item.product_name"),
        col("item.category"),
        col("item.quantity").cast("int"),
        col("item.unit_price").cast("decimal(10,2)"),
        col("item.subtotal").cast("decimal(10,2)"),
        current_timestamp().alias("processed_at")
    )
    
    items_df.writeTo("iceberg.ecommerce.order_items_silver") \
           .using("iceberg") \
           .partitionedBy(month("order_date")) \
           .createOrReplace()
    
    print(f"Written {items_df.count()} records to iceberg.ecommerce.order_items_silver")

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--file_path', required=True, help='Bronze file path')
    args = parser.parse_args()
    
    spark = create_spark_session()
    
    try:
        orders_df = transform_orders(spark, args.file_path)
        write_to_iceberg(orders_df, spark)
        print("Bronze to Silver transformation completed successfully")
    except Exception as e:
        print(f"Error in transformation: {str(e)}")
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
