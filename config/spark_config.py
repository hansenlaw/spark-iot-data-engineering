import os
import sys

# Windows: force UTF-8 output so emojis in print() don't crash
if sys.platform == "win32":
    sys.stdout.reconfigure(encoding='utf-8', errors='replace')
    sys.stderr.reconfigure(encoding='utf-8', errors='replace')
    hadoop_home = "C:/hadoop"
    os.environ["HADOOP_HOME"] = hadoop_home
    os.environ["hadoop.home.dir"] = hadoop_home

from pyspark.sql import SparkSession
from pyspark.conf import SparkConf

def create_spark_session(app_name="SparkPortfolio"):
    """
    Create an optimized SparkSession for batch processing.
    """
    conf = SparkConf()
    conf.set("spark.sql.adaptive.enabled", "true")
    conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
    conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
    conf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    
    spark = SparkSession.builder \
        .appName(app_name) \
        .config(conf=conf) \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark

def get_streaming_session(app_name="SparkStreaming"):
    """
    Configure a SparkSession for streaming workloads with a temp checkpoint directory.
    """
    import tempfile
    checkpoint_dir = os.path.join(tempfile.gettempdir(), "spark_checkpoint")
    spark = SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.streaming.checkpointLocation", checkpoint_dir) \
        .config("spark.hadoop.io.nativeio.NativeIO", "false") \
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    return spark