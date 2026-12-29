import sys
from pyspark.sql import SparkSession
tz, base = sys.argv[1], sys.argv[2]
s = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
  .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
  .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
  .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
  .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
  .config("spark.sql.catalogImplementation", "in-memory")
  .config("spark.sql.session.timeZone", tz).getOrCreate())
s.sparkContext.setLogLevel("ERROR")
rows = """select id, v, timestamp_millis(ms) ts from values
  ('a', 1, 1704103200500L), ('b', 2, 1704103200000L), ('c', 3, 1704110400000L) as x(id, v, ms)"""
def show(name, path):
    df = s.read.format("hudi").load(path); df.createOrReplaceTempView("q")
    print("CASE", name, [(r.id, r.p) for r in s.sql("select id, _hoodie_partition_path p from q order by id").collect()],
          "spark > 10:00Z", [r.id for r in s.sql("select id from q where ts > timestamp'2024-01-01 10:00:00Z' order by id").collect()])
for enc in ("false", "true"):
    p = f"{base}/sql_enc_{enc}"
    s.sql(f"""create table sql_{enc} (id string, v int, ts timestamp) using hudi
      tblproperties (type='cow', primaryKey='id', 'hoodie.datasource.write.partitionpath.urlencode'='{enc}')
      partitioned by (ts) location '{p}'""")
    s.sql(f"insert into sql_{enc} {rows}"); show(f"sql_enc_{enc}", p)
    for hive in ("false", "true"):
        p = f"{base}/df_enc_{enc}_hive_{hive}"
        try:
            (s.sql(rows).write.format("hudi").option("hoodie.table.name", "t")
              .option("hoodie.datasource.write.recordkey.field", "id")
              .option("hoodie.datasource.write.partitionpath.field", "ts")
              .option("hoodie.datasource.write.partitionpath.urlencode", enc)
              .option("hoodie.datasource.write.hive_style_partitioning", hive).mode("overwrite").save(p))
            show(f"df_enc_{enc}_hive_{hive}", p)
        except Exception as e: print("CASE", f"df_enc_{enc}_hive_{hive}", "FAILED", str(e)[:200].replace("\n", " "))
