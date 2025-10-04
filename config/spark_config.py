from pyspark.sql import SparkSession
from pyspark.conf import SparkConf

def create_spark_session(app_name="SparkPortfolio"):
    """
    Membuat Spark session dengan konfigurasi optimal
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
    Konfigurasi khusus untuk streaming
    """
    spark = SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoint") \
        .getOrCreate()
    
    return spark