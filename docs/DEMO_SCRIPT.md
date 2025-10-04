# Live Demo Script
## Real-time IoT Data Processing with Apache Spark

### Pre-Demo Setup (2 minutes)
```bash
# Navigate to project directory
cd /home/hansen/portfolio/spark

# Verify environment
python -c "import pyspark; print(f'PySpark {pyspark.__version__} ready!')"

# Show project structure
tree -L 2
```

**Talking Points**:
- "Today I'll demonstrate a real-time IoT processing system built with Apache Spark"
- "We're simulating 100 IoT sensors across 3 data centers in Indonesia"
- "The system processes 2-5 sensor readings per second with real-time anomaly detection"

---

### Demo Phase 1: Real-time Monitoring (3 minutes)

**Command**:
```bash
python src/streaming/kafka_consumer.py
```

**Expected Output**:
```
🏭 REAL-WORLD IoT STREAMING PIPELINE
📡 IoT Sensor Configuration:
   • 100 IoT sensors across 3 cities
   • 2 sensor readings per second
   • Temperature range: 18-40°C
   • Anomaly threshold: >35°C (overheating)

📊 PHASE 1: Real-time Sensor Monitoring (8 seconds)
Expected: 2 batches, ~8 records each

Batch 1: 4 records
sensor_001 | 28.5°C | Jakarta_DC  | active
sensor_002 | 31.2°C | Surabaya_DC | active
sensor_003 | 36.1°C | Bandung_DC  | active
sensor_004 | 29.8°C | Jakarta_DC  | active

Batch 2: 8 records
sensor_005 | 27.3°C | Surabaya_DC | active
sensor_006 | 33.9°C | Bandung_DC  | active
...
```

**Talking Points**:
- "Notice the startup delay in Batch 1 - this is normal in streaming systems"
- "Each sensor has a unique ID, temperature reading, location, and status"
- "Data is distributed across 3 data centers: Jakarta, Surabaya, and Bandung"
- "Processing happens every 4 seconds with micro-batch architecture"

---

### Demo Phase 2: Anomaly Detection (2 minutes)

**Expected Output**:
```
🚨 PHASE 2: Real-time Anomaly Detection (6 seconds)
Expected: 3 batches, showing only alerts

📊 Anomaly Batch 0: 1 records
sensor_003 | 36.1°C | Bandung_DC | active | OVERHEATING

📊 Anomaly Batch 1: 0 records
No anomalies detected

📊 Anomaly Batch 2: 2 records
sensor_007 | 37.8°C | Jakarta_DC | active | OVERHEATING
sensor_012 | 38.2°C | Surabaya_DC | active | OVERHEATING
```

**Talking Points**:
- "The system automatically filters for temperatures above 35°C"
- "Anomaly detection runs every 2 seconds for faster response time"
- "In production, these alerts would trigger notifications to maintenance teams"
- "Notice some batches have zero anomalies - this is expected behavior"

---

### Demo Phase 3: Windowed Analytics (2 minutes)

**Expected Output**:
```
📈 PHASE 3: Windowed Analytics (6 seconds)
Expected: 1 batch, aggregated statistics per location

Batch 1:
+-----------+------------------+------------+-----------------+--------------+--------------+
|location   |avg_temperature   |sensor_count|max_temperature  |unique_sensors|overheat_count|
+-----------+------------------+------------+-----------------+--------------+--------------+
|Jakarta_DC |29.1°C           |4           |37.8°C           |4             |1             |
|Surabaya_DC|27.5°C           |3           |31.2°C           |3             |0             |
|Bandung_DC |30.8°C           |5           |36.1°C           |5             |1             |
+-----------+------------------+------------+-----------------+--------------+--------------+
```

**Talking Points**:
- "This shows 1-minute windowed aggregations by location"
- "Jakarta has the highest average temperature and 1 overheating sensor"
- "Bandung has the most sensors (5) with 1 overheating incident"
- "Surabaya is performing well with no overheating sensors"
- "This data helps identify problematic locations and trends"

---

### Demo Summary (1 minute)

**Expected Output**:
```
✅ PRODUCTION STREAMING DEMO COMPLETED
📊 DYNAMIC SUMMARY (Based on Actual Data):
   • Total runtime: 20 seconds (8s + 6s + 6s)
   • Total records processed: 42 sensor readings
   • Anomalies detected: 3 alerts
   • Locations monitored: 3 (Bandung_DC, Jakarta_DC, Surabaya_DC)
   • Processing rate: 2.1 records/second
   • Anomaly rate: 7.1%
```

**Talking Points**:
- "The system processed 42 sensor readings in 20 seconds"
- "Detected 3 overheating incidents with 7.1% anomaly rate"
- "All 3 data centers were monitored successfully"
- "Processing rate of 2.1 records/second matches our configuration"
- "This demonstrates Spark's capability for real-time IoT processing"

---

### Additional Demos (Optional - 5 minutes)

#### ETL Pipeline Demo:
```bash
python src/batch_processing/etl_pipeline.py
```

#### Machine Learning Demo:
```bash
python src/ml/classification_example.py
```

#### SQL Analytics Demo:
```bash
python src/sql/spark_sql_examples.py
```

---

### Q&A Preparation

**Common Questions & Answers**:

**Q**: "How does this scale to thousands of sensors?"
**A**: "Spark can scale horizontally across multiple nodes. We'd add more worker nodes and increase partitioning for higher throughput."

**Q**: "What about data persistence?"
**A**: "In production, we'd write to Kafka, Delta Lake, or cloud storage instead of console output."

**Q**: "How accurate is the anomaly detection?"
**A**: "Current rule-based detection is 100% accurate for temperature thresholds. We can add ML-based anomaly detection for more sophisticated patterns."

**Q**: "What's the latency in real production?"
**A**: "End-to-end latency is typically 2-5 seconds, depending on batch intervals and processing complexity."

**Q**: "How do you handle sensor failures?"
**A**: "The system detects offline sensors and can implement heartbeat monitoring with configurable timeouts."

---

### Troubleshooting

**If streaming fails**:
1. Check PySpark installation: `pip install pyspark`
2. Verify Python path: `python --version`
3. Check memory: Reduce batch size if needed
4. Restart with: `python src/streaming/kafka_consumer.py`

**If output is messy**:
- This is normal with multiple streaming queries
- Emphasize that production systems use separate sinks
- Show how each phase runs sequentially for clarity

**If performance is slow**:
- Mention this is single-node demo
- Production would use cluster deployment
- Emphasize scalability potential