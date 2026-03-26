# IoT Data Engineering with Apache Spark

A local Spark project that simulates an IoT sensor network across three Indonesian data centers — Jakarta, Surabaya, and Bandung. Covers six data engineering patterns in a single repo: batch ETL, a 5-step daily pipeline, micro-batch streaming with anomaly detection, data quality validation, Spark SQL analytics, and an MLlib classification pipeline.

All six modules run and produce verified output. No mocked results.

**GitHub:** [github.com/hansenlaw/spark-iot-data-engineering](https://github.com/hansenlaw/spark-iot-data-engineering)

---

## Architecture

```
IoT Sensors (100 sensors × 3 data centers)
            |
     ┌──────┴──────┐
     │             │
  STREAMING      BATCH
  PIPELINE      PIPELINE
     │             │
     └──────┬──────┘
            │
    ┌───────┴────────┐
    │  PROCESSING    │
    │  Data Quality  │
    │  Spark SQL     │
    │  Window Funcs  │
    └───────┬────────┘
            │
       ML PIPELINE
       RF vs LR
            │
       CSV + Console
```

---

## Modules

| File | What it does |
|---|---|
| `config/spark_config.py` | Centralized SparkSession factory with AQE, Kryo serialization, and Windows compatibility fixes |
| `src/batch_processing/etl_pipeline.py` | Classic ETL on 8 sample orders — date parsing, computed columns, analytics by category/region |
| `src/batch_processing/daily_batch_pipeline.py` | 5-step daily IoT pipeline: ingest 2,400 records → quality check → analytics → persist → report |
| `src/data_quality/data_validation.py` | 4-stage quality framework on intentionally dirty data: profile → validate → cleanse → score |
| `src/sql/spark_sql_examples.py` | 10 SQL demos: basic SELECT through window functions, CTEs, LAG, RANK, and CASE |
| `src/streaming/kafka_consumer.py` | 3-phase micro-batch streaming: real-time monitoring → anomaly detection → windowed aggregation |
| `src/ml/classification_example.py` | Random Forest vs Logistic Regression on Iris data with feature importance analysis |

---

## Quick Start

**Prerequisites:** Python 3.8+, Java 8 or 11, 4GB+ RAM

```bash
git clone https://github.com/hansenlaw/spark-iot-data-engineering
cd spark-iot-data-engineering

pip install -r requirements.txt

# Verify
python -c "import pyspark; print(f'PySpark {pyspark.__version__} ready!')"

# Run all batch modules
python run_examples.py

# Run streaming demo (~20 seconds)
python src/streaming/kafka_consumer.py

# Run ML pipeline
python src/ml/classification_example.py
```

**Windows users:** Use `python -X utf8` if you get encoding errors in the terminal.

---

## Sample Output

**Streaming (kafka_consumer.py):**
```
=== PHASE 1: Real-time Sensor Monitoring ===
sensor_id  | temperature | humidity | location    | status
sensor_001 | 24.3°C      | 62.1%    | Jakarta_DC  | active
sensor_002 | 27.8°C      | 55.4%    | Surabaya_DC | active
sensor_003 | 36.4°C      | 48.7%    | Bandung_DC  | active
...

=== PHASE 2: Anomaly Detection ===
sensor_003 | 36.4°C | Bandung_DC  | OVERHEATING
sensor_007 | 38.1°C | Jakarta_DC  | OVERHEATING
...

=== PHASE 3: Windowed Analytics ===
location      | avg_temp | max_temp | sensor_count | overheat_count
Bandung_DC    | 28.1°C   | 42.5°C   | 40           | 10
Surabaya_DC   | 29.1°C   | 41.2°C   | 41           | 10
Jakarta_DC    | 28.8°C   | 40.8°C   | 39           | 7

=== SUMMARY ===
Total records processed : 100
Anomalies detected      : 16 (16.0% rate)
Processing rate         : 5.0 records/second
Locations monitored     : 3
```

**Daily Batch (daily_batch_pipeline.py):**
```
Step 1/5  Generating IoT data for 2024-01-01...  2,400 records
Step 2/5  Running data quality check...           97.0% quality score
Step 3/5  Processing daily analytics...           hourly + location summaries
Step 4/5  Saving to ./data/...                    2 CSV files written
Step 5/5  Daily report generated

Location     | Total Readings | Overheating | Offline
Jakarta_DC   | 792            | 25          | 17
Bandung_DC   | 775            | 14          | 17
Surabaya_DC  | 761            | 27          | 14
```

**ML Pipeline (classification_example.py):**
```
Model          | Accuracy | Precision | Recall
Random Forest  | 1.0000   | 1.0000    | 1.0000
Logistic Reg   | 0.7500   | 0.6250    | 0.7500

Feature Importance (Random Forest):
petal_width  : 0.7165
petal_length : 0.1824
sepal_length : 0.1011
sepal_width  : 0.0000
```

---

## Project Structure

```
spark-iot-data-engineering/
│
├── run_examples.py                   # Runs all 4 batch modules in sequence
├── requirements.txt
├── README.md
│
├── config/
│   └── spark_config.py              # SparkSession factory, Windows fixes, AQE config
│
├── src/
│   ├── streaming/
│   │   └── kafka_consumer.py        # 3-phase streaming demo (~20s runtime)
│   ├── batch_processing/
│   │   ├── etl_pipeline.py          # ETL on sample order data
│   │   └── daily_batch_pipeline.py  # Full daily IoT batch pipeline
│   ├── data_quality/
│   │   └── data_validation.py       # Quality framework with dirty test data
│   ├── sql/
│   │   └── spark_sql_examples.py    # 10 SQL + DataFrame API examples
│   └── ml/
│       └── classification_example.py
│
├── notebooks/
│   └── spark_portfolio_demo.ipynb
│
├── docs/
│   ├── PRESENTATION_OUTLINE.md
│   ├── DEMO_SCRIPT.md
│   └── POWERPOINT_CONTENT.md
│
└── data/                            # Auto-generated on first run
    ├── daily_raw_2024-01-01/        # 2,400 sensor records
    ├── daily_summary_2024-01-01/    # 3 location summaries
    ├── processed_orders/            # 8 transformed orders
    └── validation_data/             # 5 validated records
```

---

## Tech Stack

| Component | Technology | Version |
|---|---|---|
| Processing engine | Apache Spark (PySpark) | 3.5.0 |
| Language | Python | 3.8+ |
| JVM runtime | Java | 8 or 11 |
| Machine learning | Spark MLlib | 3.5.0 |
| Data I/O | pandas | 2.0.3 |
| Notebooks | Jupyter | 1.0.0 |
| Visualization | Matplotlib, Seaborn | — |

---

## Spark Features Used

Adaptive Query Execution (AQE), Kryo serialization, micro-batch streaming, windowed aggregations, `approx_count_distinct`, `F.lag()`, `RANK()` / `ROW_NUMBER()` over window specs, CTEs, `StringIndexer`, `VectorAssembler`, `StandardScaler`, `Pipeline` API, `MulticlassClassificationEvaluator`, and feature importance extraction from a trained Random Forest model.

---

## Running Individual Modules

```bash
python src/batch_processing/etl_pipeline.py
python src/sql/spark_sql_examples.py
python src/data_quality/data_validation.py
python src/batch_processing/daily_batch_pipeline.py
python src/streaming/kafka_consumer.py
python src/ml/classification_example.py
```

Each script creates its own SparkSession and writes output files to `./data/`. The `data/` directory is auto-created on first run; nothing needs to be set up manually.

---

## Notes on Engineering Decisions

**Why pandas for CSV writes instead of `df.write.csv()`?**
Spark's native CSV writer on Windows requires `winutils.exe` and matching Hadoop DLLs. Using `df.toPandas().to_csv()` removes this dependency while keeping the Spark processing logic intact.

**Why subprocess in run_examples.py instead of direct imports?**
Running each script in a separate process avoids SparkContext conflicts. Each script calls `spark.stop()` at the end, and relying on the same JVM process caused issues during development.

**Why micro-batch instead of Structured Streaming for the streaming demo?**
The streaming module demonstrates the same concepts (windowed aggregation, anomaly detection, event ordering) without requiring an external Kafka broker. It runs entirely from Python standard library.

---

## Contact

- **GitHub:** [github.com/hansenlaw](https://github.com/hansenlaw)
