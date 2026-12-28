import os, sys
from pyspark.sql import SparkSession
spark = (SparkSession.builder.master("local[2]").config("spark.driver.memory", "2g")
  .config("spark.jars", sys.argv[2]).config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
  .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
  .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog").getOrCreate())
spark.sparkContext.setLogLevel("OFF")
for d in sorted(os.listdir(sys.argv[1])):
    for mdt in ("false", "true"):
        try:
            df = spark.read.format("hudi").option("hoodie.metadata.enable", mdt).load(sys.argv[1] + "/" + d).select("id", "v")
            rows = df.collect()
            five = sorted(r["v"] for r in rows if r["id"] == 5)
            print("SPARK", d, "metadata", mdt, "rows", len(rows), "ids", len({r["id"] for r in rows}), "v of id 5:", five, flush=True)
        except Exception as e:
            print("SPARK", d, "metadata", mdt, "error", str(e).split("\n")[0][:250], flush=True)
spark.stop()
