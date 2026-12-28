import glob, sys
from pyspark.sql import SparkSession
s = (SparkSession.builder.master("local[4]").config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
  .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
  .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
  .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
  .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar").getOrCreate())
s.sparkContext.setLogLevel("ERROR")
for retained in (None, "50", "25"):
    p = f"{sys.argv[1]}/java_{retained}"; counts = []
    o = {"hoodie.table.name": "t", "hoodie.datasource.write.recordkey.field": "id", "hoodie.datasource.write.partitionpath.field": "",
         "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
         "hoodie.datasource.write.operation": "insert", "hoodie.insert.shuffle.parallelism": "1"}
    if retained: o["hoodie.clean.commits.retained"] = retained
    try:
        for i in range(60):
            s.createDataFrame([(f"k{i}", i)], "id string, v long").coalesce(1).write.format("hudi").options(**o).mode("append").save(p)
            counts.append(len(glob.glob(p + "/.hoodie/timeline/*.commit")))
    except Exception as e:
        print("REPRO java error", retained, len(counts), str(e)[:600].replace("\n", " "))
    print("REPRO java retained", retained, "most", max(counts or [0]), "counts", counts)
