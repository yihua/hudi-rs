import json, os, sys, io, contextlib, shutil
from pyspark.sql import SparkSession
steps = json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "blocks.json")))
label = sys.argv[1]; shutil.rmtree("/tmp/timestamp_units", ignore_errors=True)
spark = (SparkSession.builder.master("local[2]").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
  .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
  .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog").getOrCreate())
env = {"spark": spark}
for code in steps:
    out = io.StringIO()
    with contextlib.redirect_stdout(out): exec(code, env)
print("UNITS", label, "issue steps print", out.getvalue().strip(), flush=True)
from hudi import HudiReadOptions, HudiTable
def ids(*f): return sorted(r["id"] for b in HudiTable("/tmp/timestamp_units").read(HudiReadOptions(filters=list(f))) for r in b.to_pylist())
for f in [("at", "=", "2024-01-01T12:00:00Z"), ("at", "<", "2025-01-01T00:00:00Z"), ("at", ">", "2025-01-01T00:00:00Z"), ("at", "=", "2026-01-01T12:00:00Z"), ("at", "<", "2020-01-01T00:00:00Z")]:
    print("UNITS", label, f, ids(f), flush=True)
