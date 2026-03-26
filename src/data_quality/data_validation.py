import sys
import os
sys.path.append(os.path.join(os.path.dirname(__file__), '../../'))

from pyspark.sql import functions as F
from pyspark.sql.types import *
from config.spark_config import create_spark_session

def create_sample_data_with_quality_issues(spark):
    """Create a 10-record test dataset with 7 intentionally injected quality issues."""
    schema = StructType([
        StructField("sensor_id", StringType(), True),
        StructField("temperature", DoubleType(), True),
        StructField("humidity", DoubleType(), True),
        StructField("timestamp", StringType(), True),
        StructField("location", StringType(), True),
        StructField("battery_level", IntegerType(), True)
    ])

    # 3 valid records, 7 with injected defects
    data = [
        ("sensor_001", 25.5, 60.2, "2024-01-01 10:00:00", "Jakarta", 85),
        ("sensor_002", None, 55.8, "2024-01-01 10:01:00", "Surabaya", 90),  # Missing temperature
        ("sensor_003", 150.0, 45.3, "2024-01-01 10:02:00", "Bandung", 75),  # Invalid temperature
        ("sensor_004", 28.9, None, "2024-01-01 10:03:00", "Jakarta", 80),   # Missing humidity
        ("sensor_005", 22.1, 65.7, None, "Medan", 70),                      # Missing timestamp
        ("sensor_006", 30.5, 120.0, "2024-01-01 10:05:00", "Yogyakarta", 85), # Invalid humidity
        ("sensor_007", 26.8, 58.4, "2024-01-01 10:06:00", None, 90),        # Missing location
        ("sensor_008", 24.3, 62.1, "2024-01-01 10:07:00", "Bali", -10),     # Invalid battery
        ("sensor_009", 29.7, 55.9, "2024-01-01 10:08:00", "Semarang", 95),  # Valid record
        ("sensor_010", 27.2, 59.3, "2024-01-01 10:09:00", "Palembang", 88), # Valid record
    ]
    
    return spark.createDataFrame(data, schema)

def data_profiling(df):
    """Profile the dataset: null counts per column, schema, and statistical summary."""
    print("=== DATA PROFILING REPORT ===")
    
    total_records = df.count()
    print(f"Total Records: {total_records}")
    
    # Null value analysis
    print("\n1. NULL VALUE ANALYSIS:")
    for column in df.columns:
        null_count = df.filter(F.col(column).isNull()).count()
        null_percentage = (null_count / total_records) * 100
        print(f"   {column}: {null_count} nulls ({null_percentage:.1f}%)")
    
    # Data type validation
    print("\n2. DATA TYPE VALIDATION:")
    df.printSchema()
    
    # Statistical summary for numeric columns
    print("\n3. STATISTICAL SUMMARY:")
    numeric_columns = ["temperature", "humidity", "battery_level"]
    df.select(numeric_columns).describe().show()

def validate_business_rules(df):
    """Check IoT sensor data against defined business rules and report violations."""
    print("\n=== BUSINESS RULES VALIDATION ===")
    
    # Rule 1: Temperature range validation (realistic range: -50 to 80°C)
    invalid_temp = df.filter(
        (F.col("temperature").isNotNull()) & 
        ((F.col("temperature") < -50) | (F.col("temperature") > 80))
    )
    temp_violations = invalid_temp.count()
    print(f"1. Temperature Range Violations: {temp_violations}")
    if temp_violations > 0:
        print("   Invalid temperature records:")
        invalid_temp.select("sensor_id", "temperature", "location").show()
    
    # Rule 2: Humidity range validation (0-100%)
    invalid_humidity = df.filter(
        (F.col("humidity").isNotNull()) & 
        ((F.col("humidity") < 0) | (F.col("humidity") > 100))
    )
    humidity_violations = invalid_humidity.count()
    print(f"2. Humidity Range Violations: {humidity_violations}")
    if humidity_violations > 0:
        print("   Invalid humidity records:")
        invalid_humidity.select("sensor_id", "humidity", "location").show()
    
    # Rule 3: Battery level validation (0-100%)
    invalid_battery = df.filter(
        (F.col("battery_level").isNotNull()) & 
        ((F.col("battery_level") < 0) | (F.col("battery_level") > 100))
    )
    battery_violations = invalid_battery.count()
    print(f"3. Battery Level Violations: {battery_violations}")
    if battery_violations > 0:
        print("   Invalid battery records:")
        invalid_battery.select("sensor_id", "battery_level", "location").show()
    
    # Rule 4: Required fields validation
    required_fields = ["sensor_id", "timestamp", "location"]
    for field in required_fields:
        missing_count = df.filter(F.col(field).isNull()).count()
        print(f"4. Missing {field}: {missing_count} records")

def data_cleansing(df):
    """Remove records that fail validation rules and fill remaining nulls with defaults."""
    print("\n=== DATA CLEANSING PROCESS ===")
    
    original_count = df.count()
    print(f"Original record count: {original_count}")
    
    # Step 1: Remove records with missing critical fields
    df_clean = df.filter(
        F.col("sensor_id").isNotNull() & 
        F.col("timestamp").isNotNull() & 
        F.col("location").isNotNull()
    )
    after_required = df_clean.count()
    print(f"After removing missing critical fields: {after_required}")
    
    # Step 2: Fix data type issues
    df_clean = df_clean.withColumn("timestamp", F.to_timestamp("timestamp", "yyyy-MM-dd HH:mm:ss"))
    
    # Step 3: Remove invalid ranges
    df_clean = df_clean.filter(
        (F.col("temperature").isNull() | 
         ((F.col("temperature") >= -50) & (F.col("temperature") <= 80))) &
        (F.col("humidity").isNull() | 
         ((F.col("humidity") >= 0) & (F.col("humidity") <= 100))) &
        (F.col("battery_level").isNull() | 
         ((F.col("battery_level") >= 0) & (F.col("battery_level") <= 100)))
    )
    after_range_validation = df_clean.count()
    print(f"After range validation: {after_range_validation}")
    
    # Step 4: Fill missing values with defaults or interpolation
    df_clean = df_clean.fillna({
        "temperature": 25.0,  # Default room temperature
        "humidity": 50.0,     # Default humidity
        "battery_level": 100  # Assume full battery if missing
    })
    
    final_count = df_clean.count()
    print(f"Final clean record count: {final_count}")
    
    # Data quality score
    quality_score = (final_count / original_count) * 100
    print(f"Data Quality Score: {quality_score:.1f}%")
    
    return df_clean

def create_data_quality_report(df_original, df_clean):
    """Print a before/after summary with quality score and completeness per column."""
    print("\n=== DATA QUALITY REPORT ===")
    
    original_count = df_original.count()
    clean_count = df_clean.count()
    rejected_count = original_count - clean_count
    
    print(f"📊 Processing Summary:")
    print(f"   • Original records: {original_count}")
    print(f"   • Clean records: {clean_count}")
    print(f"   • Rejected records: {rejected_count}")
    print(f"   • Data quality score: {(clean_count/original_count)*100:.1f}%")
    
    # Quality metrics by location
    print(f"\n📍 Quality by Location:")
    quality_by_location = df_clean.groupBy("location").agg(
        F.count("*").alias("record_count"),
        F.avg("temperature").alias("avg_temperature"),
        F.avg("humidity").alias("avg_humidity"),
        F.avg("battery_level").alias("avg_battery")
    ).orderBy("location")
    
    quality_by_location.show()
    
    # Data completeness analysis
    print(f"\n✅ Data Completeness:")
    for column in df_clean.columns:
        non_null_count = df_clean.filter(F.col(column).isNotNull()).count()
        completeness = (non_null_count / clean_count) * 100
        print(f"   • {column}: {completeness:.1f}% complete")

def main():
    """Main data quality validation pipeline"""
    spark = create_spark_session("Data_Quality_Validation")
    
    try:
        print("🔍 Starting Data Quality Validation Pipeline...")
        
        # Load sample data with quality issues
        print("\n1. Loading sample data with quality issues...")
        df_raw = create_sample_data_with_quality_issues(spark)
        
        print("Raw data sample:")
        df_raw.show()
        
        # Data profiling
        print("\n2. Performing data profiling...")
        data_profiling(df_raw)
        
        # Business rules validation
        print("\n3. Validating business rules...")
        validate_business_rules(df_raw)
        
        # Data cleansing
        print("\n4. Performing data cleansing...")
        df_clean = data_cleansing(df_raw)
        
        print("\nCleaned data sample:")
        df_clean.show()
        
        # Generate quality report
        print("\n5. Generating data quality report...")
        create_data_quality_report(df_raw, df_clean)
        
        # Save clean data via pandas (Windows compatible)
        import os
        output_path = "./data/validation_data"
        os.makedirs(output_path, exist_ok=True)
        output_file = os.path.join(output_path, "clean_sensor_data.csv")
        df_clean.toPandas().to_csv(output_file, index=False)
        print(f"\n💾 Clean data saved to CSV: {output_file}")
        
        print("\n✅ Data Quality Validation Pipeline completed successfully!")
        
    except Exception as e:
        print(f"❌ Error in data quality pipeline: {str(e)}")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()