import sys
import os
sys.path.append(os.path.join(os.path.dirname(__file__), '../../'))

from pyspark.sql import functions as F
from pyspark.sql.types import *
from config.spark_config import get_streaming_session
import json

# Global counters for dynamic summary
total_records_processed = 0
total_anomalies_detected = 0
total_locations_seen = set()

def create_iot_sensor_stream(spark):
    """Simulasi real IoT sensor stream - 100 sensors, 5 records/second"""
    print("📡 IoT Sensor Configuration:")
    print("   • 100 IoT sensors across 3 cities")
    print("   • 5 sensor readings per second")
    print("   • Temperature range: 18-40°C")
    print("   • Humidity range: 30-80%")
    print("   • Anomaly threshold: >35°C (overheating)")
    print()
    
    # Real-world IoT throughput: 5 records/second
    rate_stream = spark.readStream \
        .format("rate") \
        .option("rowsPerSecond", 5) \
        .load()
    
    # Transform ke realistic sensor data
    sensor_stream = rate_stream.select(
        # 100 different sensors (sensor_001 to sensor_100)
        F.concat(F.lit("sensor_"), F.lpad((F.col("value") % 100 + 1).cast("string"), 3, "0")).alias("sensor_id"),
        
        # Realistic temperature with some sensors prone to overheating
        F.when(F.col("value") % 20 == 0, F.rand() * 8 + 35)  # 5% sensors overheat (35-43°C)
         .otherwise(F.rand() * 22 + 18).alias("temperature"),  # Normal range (18-40°C)
        
        # Realistic humidity
        (F.rand() * 50 + 30).alias("humidity"),  # 30-80%
        
        F.col("timestamp"),
        
        # Distribute sensors across 3 data centers
        F.when(F.col("value") % 3 == 0, "Jakarta_DC")
         .when(F.col("value") % 3 == 1, "Surabaya_DC")
         .otherwise("Bandung_DC").alias("location"),
        
        # Add device status
        F.when(F.col("value") % 50 == 0, "maintenance")
         .when(F.col("value") % 100 == 0, "offline")
         .otherwise("active").alias("status")
    )
    
    return sensor_stream

def process_streaming_data(df):
    """Real-time analytics dengan windowed aggregations"""
    
    # Simple windowed aggregations (1 menit window)
    windowed_analytics = df \
        .withWatermark("timestamp", "2 minutes") \
        .groupBy(
            F.window("timestamp", "1 minute"),
            "location"
        ) \
        .agg(
            F.avg("temperature").alias("avg_temperature"),
            F.avg("humidity").alias("avg_humidity"),
            F.count("sensor_id").alias("sensor_count"),
            F.max("temperature").alias("max_temperature"),
            F.min("temperature").alias("min_temperature"),
            # Use approx_count_distinct instead of countDistinct
            F.approx_count_distinct("sensor_id").alias("unique_sensors"),
            # Simplified overheat calculation
            F.sum(F.when(F.col("temperature") > 35, 1).otherwise(0)).alias("overheat_count")
        ) \
        .filter(F.col("sensor_count") > 0)  # Only show windows with data
    
    return windowed_analytics

def detect_anomalies(df):
    """Real-time anomaly detection untuk overheating sensors"""
    return df.filter(
        (F.col("temperature") > 35) |  # Overheating
        (F.col("status") == "offline")  # Offline sensors
    ).select(
        "sensor_id", "temperature", "location", "status", "timestamp",
        F.when(F.col("temperature") > 35, "OVERHEATING")
         .when(F.col("status") == "offline", "OFFLINE")
         .otherwise("UNKNOWN").alias("alert_type")
    )

def count_batch_data(df, epoch_id, phase_name):
    """Custom function to count records per batch"""
    global total_records_processed, total_anomalies_detected, total_locations_seen
    
    batch_count = df.count()
    total_records_processed += batch_count
    
    if phase_name == "anomaly":
        total_anomalies_detected += batch_count
    
    if phase_name == "monitoring":
        locations = df.select("location").distinct().collect()
        for row in locations:
            total_locations_seen.add(row["location"])
    
    print(f"📊 {phase_name.title()} Batch {epoch_id}: {batch_count} records")

def main():
    """Real-world IoT streaming pipeline demo"""
    global total_records_processed, total_anomalies_detected, total_locations_seen
    
    spark = get_streaming_session("IoT_Production_Streaming")
    
    try:
        print("🏭 REAL-WORLD IoT STREAMING PIPELINE")
        print("=" * 60)
        
        # Reset counters
        total_records_processed = 0
        total_anomalies_detected = 0
        total_locations_seen = set()
        
        # Create IoT sensor stream
        sensor_stream = create_iot_sensor_stream(spark)
        
        print("⏱️  STREAMING SCHEDULE:")
        print("   • Monitoring: Every 4 seconds (20 records per batch)")
        print("   • Anomalies: Every 2 seconds (4 records per batch)")
        print("   • Analytics: Every 4 seconds (aggregated data)")
        print("=" * 60)
        
        # Demo 1: Real-time monitoring
        print("\n📊 PHASE 1: Real-time Sensor Monitoring (8 seconds)")
        print("Expected: 2 batches, ~20 records each")
        print("-" * 50)
        
        monitoring_query = sensor_stream \
            .select("sensor_id", "temperature", "humidity", "location", "status") \
            .writeStream \
            .foreachBatch(lambda df, epoch: (
                count_batch_data(df, epoch, "monitoring"),
                df.show(8, truncate=False)
            )) \
            .trigger(processingTime='4 seconds') \
            .start()
        
        monitoring_query.awaitTermination(8)
        monitoring_query.stop()
        
        # Demo 2: Anomaly detection
        print("\n🚨 PHASE 2: Real-time Anomaly Detection (6 seconds)")
        print("Expected: 3 batches, ~10 records each, showing only alerts")
        print("-" * 50)
        
        anomalies = detect_anomalies(sensor_stream)
        
        anomaly_query = anomalies \
            .writeStream \
            .foreachBatch(lambda df, epoch: (
                count_batch_data(df, epoch, "anomaly"),
                df.show(5, truncate=False) if df.count() > 0 else print("No anomalies detected")
            )) \
            .trigger(processingTime='2 seconds') \
            .start()
        
        anomaly_query.awaitTermination(6)
        anomaly_query.stop()
        
        # Demo 3: Windowed analytics
        print("\n📈 PHASE 3: Windowed Analytics (6 seconds)")
        print("Expected: 1 batch, aggregated statistics per location")
        print("-" * 50)
        
        windowed_data = process_streaming_data(sensor_stream)
        
        analytics_query = windowed_data \
            .select("location", "avg_temperature", "sensor_count", "max_temperature", "unique_sensors", "overheat_count") \
            .writeStream \
            .outputMode("update") \
            .format("console") \
            .option("truncate", False) \
            .option("numRows", 5) \
            .trigger(processingTime='4 seconds') \
            .start()
        
        analytics_query.awaitTermination(6)
        analytics_query.stop()
        
        print("\n✅ PRODUCTION STREAMING DEMO COMPLETED")
        print("📊 DYNAMIC SUMMARY (Based on Actual Data):")
        print(f"   • Total runtime: 20 seconds (8s + 6s + 6s)")
        print(f"   • Total records processed: {total_records_processed} sensor readings")
        print(f"   • Anomalies detected: {total_anomalies_detected} alerts")
        print(f"   • Locations monitored: {len(total_locations_seen)} ({', '.join(sorted(total_locations_seen))})")
        print(f"   • Processing rate: {total_records_processed/20:.1f} records/second")
        print(f"   • Anomaly rate: {(total_anomalies_detected/max(total_records_processed,1)*100):.1f}%")
        print("=" * 60)
        
    except KeyboardInterrupt:
        print("\n⏹️  Production streaming stopped by user")
    except Exception as e:
        print(f"❌ Production streaming error: {str(e)}")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()