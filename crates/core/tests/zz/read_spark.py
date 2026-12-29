import sys, glob, os
from pyspark.sql import SparkSession
tz, base = sys.argv[1], sys.argv[2]
s = (SparkSession.builder.master("local[2]").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
  .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
  .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
  .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar").config("spark.sql.session.timeZone", tz).getOrCreate())
s.sparkContext.setLogLevel("ERROR")
F = [(">10:00Z", "ts > timestamp'2024-01-01 10:00:00Z'"), (">=10:00:00.5Z", "ts >= timestamp'2024-01-01 10:00:00.5Z'"), ("=12:00Z", "ts = timestamp'2024-01-01 12:00:00Z'")]
for w in ("UTC", "America_Los_Angeles"):
    for t in ("sql_enc_false", "sql_enc_true", "df_enc_false_hive_true", "df_enc_true_hive_true"):
        try:
            s.read.format("hudi").load(f"{base}/{w}/{t}").createOrReplaceTempView("q")
            print("SPARK session", tz, "| written in", w, t, "| all", "".join(r.id for r in s.sql("select id from q order by id").collect()), *["| " + n + " = " + "".join(r.id for r in s.sql(f"select id from q where {f} order by id").collect()) for n, f in F])
        except Exception as e: print("SPARK FAIL", tz, w, t, str(e)[:200].replace("\n", " "))
