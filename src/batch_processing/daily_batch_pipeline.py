import sys
import os
sys.path.append(os.path.join(os.path.dirname(__file__), '../../'))

from pyspark.sql import functions as F
from pyspark.sql.types import *
from config.spark_config import create_spark_session
from datetime import datetime, timedelta
import random

def generate_daily_iot_data(spark, date_str="2024-01-01"):
    """Generate daily IoT sensor data untuk batch processing"""
    print(f"📅 Generating IoT data for date: {date_str}")
    
    # Generate 24 hours of data (1 reading per hour per sensor)
    data = []
    base_date = datetime.strptime(date_str, "%Y-%m-%d")
    
    sensors = [f"sensor_{i:03d}" for i in range(1, 101)]  # 100 sensors
    locations = ["Jakarta_DC", "Surabaya_DC", "Bandung_DC"]
    
    for hour in range(24):
        timestamp = base_date + timedelta(hours=hour)
        
        for i, sensor_id in enumerate(sensors):
            # Simulate realistic daily temperature patterns
            base_temp = 25 + 5 * math.sin((hour - 6) * math.pi / 12)  # Daily temperature cycle
            temp_variation = random.uniform(-3, 3)
            temperature = base_temp + temp_variation
            
            # Add some sensors with issues
            if random.random() < 0.05:  # 5% chance of issues
                if random.random() < 0.5:
                    temperature = None  # Missing reading
                else:
                    temperature = random.uniform(40, 50)  # Overheating
            
            humidity = random.uniform(40, 80)
            location = locations[i % 3]
            
            # Battery drain simulation
            battery_level = max(10, 100 - (hour * 2) + random.randint(-5, 5))
            
            # Status based on battery and issues
            if battery_level < 20:
                status = "low_battery"
            elif temperature and temperature > 40:
                status = "overheating"
            elif random.random() < 0.02:  # 2% offline
                status = "offline"
            else:
                status = "active"
            
            data.append((
                sensor_id,
                temperature,
                humidity,
                timestamp,
                location,
                battery_level,
                status,
                date_str
            ))
    
    schema = StructType([
        StructField("sensor_id", StringType(), True),
        StructField("temperature", DoubleType(), True),
        StructField("humidity", DoubleType(), True),
        StructField("timestamp", TimestampType(), True),
        StructField("location", StringType(), True),
        StructField("battery_level", IntegerType(), True),
        StructField("status", StringType(), True),
        StructField("date", StringType(), True)
    ])
    
    df = spark.createDataFrame(data, schema)
    print(f"Generated {df.count()} records for {date_str}")
    return df

def daily_data_quality_check(df):
    """Perform daily data quality checks"""
    print("\n=== DAILY DATA QUALITY REPORT ===")
    
    total_records = df.count()
    print(f"📊 Total records processed: {total_records}")
    
    # Missing data analysis
    missing_temp = df.filter(F.col("temperature").isNull()).count()
    missing_percentage = (missing_temp / total_records) * 100
    print(f"🌡️  Missing temperature readings: {missing_temp} ({missing_percentage:.1f}%)")
    
    # Status distribution
    print(f"\n📈 Sensor status distribution:")
    df.groupBy("status").count().orderBy(F.desc("count")).show()
    
    # Location-based quality
    print(f"\n📍 Data quality by location:")
    location_quality = df.groupBy("location").agg(
        F.count("*").alias("total_readings"),
        F.count("temperature").alias("valid_temp_readings"),
        F.avg("temperature").alias("avg_temperature"),
        F.avg("battery_level").alias("avg_battery")
    )
    location_quality.show()
    
    return {
        "total_records": total_records,
        "missing_temp": missing_temp,
        "quality_score": ((total_records - missing_temp) / total_records) * 100
    }

def daily_analytics_processing(df):
    """Process daily analytics and aggregations"""
    print("\n=== DAILY ANALYTICS PROCESSING ===")
    
    # Hourly aggregations
    print("1. Hourly temperature trends:")
    hourly_stats = df.filter(F.col("temperature").isNotNull()) \
        .withColumn("hour", F.hour("timestamp")) \
        .groupBy("hour", "location") \
        .agg(
            F.avg("temperature").alias("avg_temp"),
            F.max("temperature").alias("max_temp"),
            F.min("temperature").alias("min_temp"),
            F.count("*").alias("reading_count")
        ) \
        .orderBy("hour", "location")
    
    hourly_stats.show(24)
    
    # Daily summary by location
    print("\n2. Daily summary by location:")
    daily_summary = df.filter(F.col("temperature").isNotNull()) \
        .groupBy("location") \
        .agg(
            F.count("*").alias("total_readings"),
            F.avg("temperature").alias("avg_temperature"),
            F.max("temperature").alias("max_temperature"),
            F.min("temperature").alias("min_temperature"),
            F.avg("humidity").alias("avg_humidity"),
            F.avg("battery_level").alias("avg_battery"),
            F.sum(F.when(F.col("temperature") > 35, 1).otherwise(0)).alias("overheating_incidents"),
            F.sum(F.when(F.col("status") == "offline", 1).otherwise(0)).alias("offline_incidents")
        )
    
    daily_summary.show()
    
    # Anomaly detection
    print("\n3. Daily anomaly summary:")
    anomalies = df.filter(
        (F.col("temperature") > 35) | 
        (F.col("status").isin(["offline", "overheating", "low_battery"]))
    )
    
    anomaly_summary = anomalies.groupBy("location", "status").count() \
        .orderBy("location", F.desc("count"))
    
    anomaly_summary.show()
    
    return daily_summary, hourly_stats, anomaly_summary

def save_processed_data(df, daily_summary, date_str):
    """Save processed data to CSV in data folder"""
    print(f"\n💾 Saving processed data for {date_str}...")
    
    # Save raw data to CSV
    df.coalesce(1) \
        .write \
        .mode("overwrite") \
        .option("header", "true") \
        .csv(f"./data/daily_raw_{date_str}")
    
    # Save daily summary to CSV
    daily_summary.coalesce(1) \
        .write \
        .mode("overwrite") \
        .option("header", "true") \
        .csv(f"./data/daily_summary_{date_str}")
    
    print(f"✅ Data saved to CSV files in ./data/ folder")
    print(f"   • Raw data: ./data/daily_raw_{date_str}/")
    print(f"   • Summary: ./data/daily_summary_{date_str}/")

def generate_daily_report(quality_metrics, date_str):
    """Generate daily processing report"""
    print(f"\n📋 DAILY PROCESSING REPORT - {date_str}")
    print("=" * 50)
    print(f"📊 Processing Summary:")
    print(f"   • Date processed: {date_str}")
    print(f"   • Total records: {quality_metrics['total_records']:,}")
    print(f"   • Data quality score: {quality_metrics['quality_score']:.1f}%")
    print(f"   • Missing readings: {quality_metrics['missing_temp']}")
    print(f"   • Processing status: ✅ COMPLETED")
    print("=" * 50)

def main():
    """Main daily batch processing pipeline"""
    spark = create_spark_session("Daily_IoT_Batch_Pipeline")
    
    try:
        print("🏭 DAILY IoT DATA PROCESSING PIPELINE")
        print("=" * 60)
        
        # Process data for specific date (can be parameterized)
        process_date = "2024-01-01"
        
        print(f"📅 Processing IoT data for: {process_date}")
        print("=" * 60)
        
        # Step 1: Generate/Load daily data
        print("\n📥 STEP 1: Data Ingestion")
        df_raw = generate_daily_iot_data(spark, process_date)
        
        # Step 2: Data quality checks
        print("\n🔍 STEP 2: Data Quality Validation")
        quality_metrics = daily_data_quality_check(df_raw)
        
        # Step 3: Data processing and analytics
        print("\n⚙️ STEP 3: Analytics Processing")
        daily_summary, hourly_stats, anomaly_summary = daily_analytics_processing(df_raw)
        
        # Step 4: Save processed data
        print("\n💾 STEP 4: Data Persistence")
        save_processed_data(df_raw, daily_summary, process_date)
        
        # Step 5: Generate report
        print("\n📋 STEP 5: Report Generation")
        generate_daily_report(quality_metrics, process_date)
        
        print(f"\n✅ Daily batch processing completed successfully!")
        print(f"🕐 Processing time: ~30 seconds for 24 hours of IoT data")
        
    except Exception as e:
        print(f"❌ Error in daily batch pipeline: {str(e)}")
    finally:
        spark.stop()

if __name__ == "__main__":
    import math
    main()