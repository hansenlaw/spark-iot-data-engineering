import sys
import os
sys.path.append(os.path.join(os.path.dirname(__file__), '../../'))

from pyspark.sql import functions as F
from pyspark.sql.types import *
from config.spark_config import create_spark_session

def create_sample_data(spark):
    """Create sample order data for the ETL demonstration."""
    schema = StructType([
        StructField("order_id", IntegerType(), True),
        StructField("customer_id", IntegerType(), True),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("price", DoubleType(), True),
        StructField("order_date", StringType(), True),
        StructField("region", StringType(), True)
    ])
    
    data = [
        (1, 101, "Laptop", "Electronics", 1, 1200.00, "2024-01-15", "Jakarta"),
        (2, 102, "Mouse", "Electronics", 2, 25.00, "2024-01-16", "Surabaya"),
        (3, 103, "Keyboard", "Electronics", 1, 75.00, "2024-01-17", "Bandung"),
        (4, 101, "Monitor", "Electronics", 1, 300.00, "2024-01-18", "Jakarta"),
        (5, 104, "Chair", "Furniture", 1, 150.00, "2024-01-19", "Medan"),
        (6, 105, "Desk", "Furniture", 1, 200.00, "2024-01-20", "Yogyakarta"),
        (7, 102, "Headphones", "Electronics", 1, 100.00, "2024-01-21", "Surabaya"),
        (8, 106, "Book", "Education", 3, 20.00, "2024-01-22", "Bali"),
    ]
    
    return spark.createDataFrame(data, schema)

def extract_data(spark, file_path=None):
    """Extract data from a CSV file, or generate sample data if no path is given."""
    if file_path:
        return spark.read.option("header", "true").csv(file_path)
    else:
        return create_sample_data(spark)

def transform_data(df):
    """Clean and compute derived columns: parse dates, compute totals, filter invalid rows."""
    df = df.withColumn("order_date", F.to_date("order_date", "yyyy-MM-dd"))
    df = df.withColumn("total_amount", F.col("quantity") * F.col("price"))
    df = df.withColumn("year", F.year("order_date"))
    df = df.withColumn("month", F.month("order_date"))
    df = df.filter(F.col("quantity") > 0)
    df = df.filter(F.col("price") > 0)
    return df

def load_data(df, output_path):
    """Write transformed data to CSV using pandas (avoids Hadoop native library dependency)."""
    import os
    os.makedirs(output_path, exist_ok=True)
    output_file = os.path.join(output_path, "processed_orders.csv")
    df.toPandas().to_csv(output_file, index=False)
    print(f"✅ Data saved to CSV: {output_file}")

def generate_analytics(df):
    """Generate sales summaries by category, customer, and region."""
    print("=== ANALYTICS RESULTS ===")

    category_sales = df.groupBy("category") \
        .agg(F.sum("total_amount").alias("total_sales"),
             F.count("order_id").alias("order_count")) \
        .orderBy(F.desc("total_sales"))

    print("\n1. Sales by Category:")
    category_sales.show()

    customer_sales = df.groupBy("customer_id") \
        .agg(F.sum("total_amount").alias("total_spent"),
             F.count("order_id").alias("order_count")) \
        .orderBy(F.desc("total_spent"))

    print("\n2. Top Customers:")
    customer_sales.show(5)

    region_sales = df.groupBy("region") \
        .agg(F.sum("total_amount").alias("total_sales")) \
        .orderBy(F.desc("total_sales"))

    print("\n3. Sales by Region:")
    region_sales.show()

def main():
    """Main ETL pipeline"""
    spark = create_spark_session("ETL_Pipeline")
    
    try:
        print("Starting ETL Pipeline...")
        
        # Extract
        print("1. Extracting data...")
        raw_df = extract_data(spark)
        print(f"Extracted {raw_df.count()} records")
        
        # Transform
        print("2. Transforming data...")
        transformed_df = transform_data(raw_df)
        print(f"Transformed data ready with {transformed_df.count()} records")
        
        # Load
        print("3. Loading data...")
        output_path = "./data/processed_orders"
        load_data(transformed_df, output_path)
        
        # Analytics
        print("4. Generating analytics...")
        generate_analytics(transformed_df)
        
        print("\nETL Pipeline completed successfully!")
        
    except Exception as e:
        print(f"Error in ETL pipeline: {str(e)}")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()