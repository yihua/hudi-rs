import os, sys
from pyspark.sql import SparkSession
V = sys.argv[1]
def one(f):
    try: return f()
    except BaseException as e: return "ERROR " + " ".join(str(e).split())[:230]
spark = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer").config("spark.sql.session.timeZone", "UTC")
     .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension").config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog").getOrCreate())
spark.sparkContext.setLogLevel("OFF")
