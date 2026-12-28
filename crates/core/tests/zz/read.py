import sys
from pyspark.sql import SparkSession
s = (SparkSession.builder.master("local[4]").config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
  .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
  .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
  .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
  .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
  .config("spark.sql.catalogImplementation", "in-memory").getOrCreate())
s.sparkContext.setLogLevel("ERROR")
W = []
for c in ("value", "f32"):
    t = "D" if c == "value" else "F"
    W += [f"{c} {op} {v}{t}" for op in (">", ">=", "<", "<=", "=", "!=") for v in ("1.0", "5.0", "10.0", "30.0")]
    W += [f"NOT ({c} > 5.0{t})", f"NOT ({c} < 5.0{t})", f"NOT ({c} = 10.0{t})", f"isnan({c})", f"NOT isnan({c})", f"{c} is null", f"{c} is not null",
          f"{c} in (10.0{t}, 4.0{t})", f"{c} not in (10.0{t}, 4.0{t})", f"{c} between 5.0{t} and 30.0{t}", f"{c} = {'double' if t=='D' else 'float'}('NaN')",
          f"{c} >= {'double' if t=='D' else 'float'}('NaN')", f"{c} < {'double' if t=='D' else 'float'}('NaN')", f"{c} < 5.0{t} and ts = 1", f"{c} > 5.0{t} and ts = 1", f"{c} > 5.0{t} or ts = 2"]
for c in ("value", "f32"):
    f = "double" if c == "value" else "float"
    W += [f"{c} {op} {f}('Infinity')" for op in ("!=", "=", ">", ">=", "<", "<=")] + [f"{c} != {f}('NaN')", f"{c} > {f}('NaN')", f"{c} <= {f}('NaN')", f"{c} in ({f}('NaN'), 1.0)"]
def ids(p, w, skip):
    r = (s.read.format("hudi").option("hoodie.metadata.enable", "true" if skip else "false").option("hoodie.enable.data.skipping", "true" if skip else "false")
         .option("hoodie.metadata.index.column.stats.enable", "true" if skip else "false").option("hoodie.metadata.index.partition.stats.enable", "true" if skip and not p.endswith("@off") else "false").load(p.replace("@off", "")).where(w))
    files = len(r.inputFiles()) if skip else 0
    return sorted(x.id for x in r.select("id").collect())
for p in sys.argv[1:]:
    n = "/".join(p.rstrip("/").split("/")[-2:]); bad = 0
    for w in W:
        a, b = ids(p, w, False), ids(p, w, True)
        if a != b:
            bad += 1; print("MISMATCH", n, "|", w, "| all files", a, "| with skipping", b, "| lost", sorted(set(a) - set(b)))
    print("SUMMARY", n, len(W), "filters", bad, "wrong")
