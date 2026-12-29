"""spark.py <tables dir>: the same tables read by Spark, with and without the metadata table."""
import os, sys
from pyspark.sql import SparkSession
s = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
  .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension").config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
  .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar").getOrCreate())
s.sparkContext.setLogLevel("OFF")
for t in sorted(os.listdir(sys.argv[1])):
    for m in ("true", "false"):
        try: r = sorted((x.id, x.value) for x in s.read.format("hudi").option("hoodie.metadata.enable", m).load(f"{sys.argv[1]}/{t}").where("id not like 'later%'").select("id", "value").collect())
        except Exception as e: r = "ERROR " + str(e)[:200].replace("\n", " ")
        print(f"R8 {t} | Spark 1.2.1 at the end, hoodie.metadata.enable={m}: {r}", flush=True)
