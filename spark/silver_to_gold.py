from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window

def create_spark_session():
    spark = SparkSession.builder \
        .appName("Silver to Gold - Ecommerce Dimensional Model") \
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

def build_dimension_customer(spark):
    """Build Customer Dimension (SCD Type 2)"""
    orders = spark.table("iceberg.ecommerce.orders_silver")
    
    # Get latest customer info
    window = Window.partitionBy("customer_id").orderBy(col("updated_at").desc())
    
    dim_customer = orders.select(
        col("customer_id"),
        col("customer_name"),
        col("customer_email"),
        col("shipping_city"),
        col("shipping_state"),
        col("shipping_country"),
        col("created_at"),
        col("updated_at")
    ).withColumn("rank", row_number().over(window)) \
     .filter(col("rank") == 1) \
     .drop("rank")
    
    # Add SCD Type 2 columns
    dim_customer = dim_customer.withColumn("effective_date", col("created_at")) \
                               .withColumn("end_date", lit(None).cast("timestamp")) \
                               .withColumn("is_current", lit(True)) \
                               .withColumn("customer_sk", monotonically_increasing_id())
    
    dim_customer.writeTo("iceberg.ecommerce.dim_customer") \
               .using("iceberg") \
               .createOrReplace()
    
    print(f"Built dim_customer with {dim_customer.count()} records")
    return dim_customer

def build_dimension_product(spark):
    """Build Product Dimension"""
    items = spark.table("iceberg.ecommerce.order_items_silver")
    
    # Aggregate product information
    window = Window.partitionBy("product_id").orderBy(col("processed_at").desc())
    
    dim_product = items.select(
        col("product_id"),
        col("product_name"),
        col("category")
    ).withColumn("rank", row_number().over(window)) \
     .filter(col("rank") == 1) \
     .drop("rank") \
     .withColumn("product_sk", monotonically_increasing_id())
    
    dim_product.writeTo("iceberg.ecommerce.dim_product") \
              .using("iceberg") \
              .createOrReplace()
    
    print(f"Built dim_product with {dim_product.count()} records")
    return dim_product

def build_dimension_date(spark):
    """Build Date Dimension"""
    orders = spark.table("iceberg.ecommerce.orders_silver")
    
    # Extract unique dates
    dates = orders.select(col("order_date").cast("date").alias("date")).distinct()
    
    dim_date = dates.select(
        col("date"),
        year(col("date")).alias("year"),
        month(col("date")).alias("month"),
        dayofmonth(col("date")).alias("day"),
        dayofweek(col("date")).alias("day_of_week"),
        weekofyear(col("date")).alias("week_of_year"),
        quarter(col("date")).alias("quarter"),
        date_format(col("date"), "MMMM").alias("month_name"),
        date_format(col("date"), "EEEE").alias("day_name")
    ).withColumn("date_sk", monotonically_increasing_id())
    
    dim_date.writeTo("iceberg.ecommerce.dim_date") \
           .using("iceberg") \
           .createOrReplace()
    
    print(f"Built dim_date with {dim_date.count()} records")
    return dim_date

def build_fact_orders(spark):
    """Build Orders Fact Table"""
    orders = spark.table("iceberg.ecommerce.orders_silver")
    dim_customer = spark.table("iceberg.ecommerce.dim_customer")
    dim_date = spark.table("iceberg.ecommerce.dim_date")
    
    # Join with dimensions
    fact_orders = orders.alias("o") \
        .join(
            dim_customer.alias("c"),
            col("o.customer_id") == col("c.customer_id"),
            "left"
        ) \
        .join(
            dim_date.alias("d"),
            col("o.order_date").cast("date") == col("d.date"),
            "left"
        ) \
        .select(
            col("o.order_id").alias("order_sk"),
            col("c.customer_sk"),
            col("d.date_sk"),
            col("o.order_date"),
            col("o.order_status"),
            col("o.payment_method"),
            col("o.total_amount"),
            size(col("o.items")).alias("item_count"),
            col("o.created_at"),
            col("o.updated_at")
        )
    
    fact_orders.writeTo("iceberg.ecommerce.fact_orders") \
              .using("iceberg") \
              .partitionedBy(month("order_date")) \
              .createOrReplace()
    
    print(f"Built fact_orders with {fact_orders.count()} records")
    return fact_orders

def build_fact_order_items(spark):
    """Build Order Items Fact Table"""
    items = spark.table("iceberg.ecommerce.order_items_silver")
    dim_product = spark.table("iceberg.ecommerce.dim_product")
    dim_date = spark.table("iceberg.ecommerce.dim_date")
    
    # Join with dimensions
    fact_items = items.alias("i") \
        .join(
            dim_product.alias("p"),
            col("i.product_id") == col("p.product_id"),
            "left"
        ) \
        .join(
            dim_date.alias("d"),
            col("i.order_date").cast("date") == col("d.date"),
            "left"
        ) \
        .select(
            col("i.order_id"),
            col("p.product_sk"),
            col("d.date_sk"),
            col("i.quantity"),
            col("i.unit_price"),
            col("i.subtotal"),
            col("i.order_date")
        ) \
        .withColumn("order_item_sk", monotonically_increasing_id())
    
    fact_items.writeTo("iceberg.ecommerce.fact_order_items") \
             .using("iceberg") \
             .partitionedBy(month("order_date")) \
             .createOrReplace()
    
    print(f"Built fact_order_items with {fact_items.count()} records")
    return fact_items

def main():
    spark = create_spark_session()
    
    try:
        print("Building dimensional model...")
        
        # Build dimensions first
        build_dimension_customer(spark)
        build_dimension_product(spark)
        build_dimension_date(spark)
        
        # Build facts
        build_fact_orders(spark)
        build_fact_order_items(spark)
        
        print("Silver to Gold transformation completed successfully")
        print("\nDimensional Model Summary:")
        print("- dim_customer: Customer dimension (SCD Type 2)")
        print("- dim_product: Product dimension")
        print("- dim_date: Date dimension")
        print("- fact_orders: Orders fact table")
        print("- fact_order_items: Order items fact table")
        
    except Exception as e:
        print(f"Error in transformation: {str(e)}")
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
