import json, pathlib
from pyspark.sql import SparkSession
spark = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
     .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension").config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog").getOrCreate())
spark.sparkContext.setLogLevel("OFF")
scope = {"spark": spark}
for i, code in enumerate(json.loads((pathlib.Path(__file__).parent / "blocks.json").read_text())):
    print("STEP block", i + 1, flush=True); scope["print"] = lambda *a: print("STEP  ", *a, flush=True); exec(code, scope)
for p in ["/tmp/late_row", "/tmp/late_row_spark"]: print("STEP spark reads", p, [r.id for r in spark.read.format("hudi").load(p).collect()], flush=True)
print("STEP END", flush=True)
