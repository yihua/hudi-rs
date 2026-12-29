# A newer row that carries the custom delete marker: does Spark delete it? And hudi-rs main, on a copy of the same Spark table.
import itertools, os, shutil, subprocess, sys
root = sys.argv[1]
if len(sys.argv) > 2:  # hudi-rs step: <path> <val>
    import pyarrow as pa
    from hudi import HudiTable
    p = sys.argv[2]
    s = pa.schema([("id", pa.string()), ("ts", pa.int64()), ("val", pa.string()), ("Op", pa.string()), ("city", pa.string())])
    try:
        HudiTable(p).upsert(pa.table({"id": ["a"], "ts": [20], "val": ["a1"], "Op": ["D"], "city": ["sf"]}, schema=s)); print("OK")
    except BaseException as e: print("ERR", str(e).replace("\n", " ")[:150])
    sys.exit()
from pyspark.sql import SparkSession
spark = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
         .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension").config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog").getOrCreate())
spark.sparkContext.setLogLevel("OFF")
P = "org.apache.hudi.common.model."
def write(p, rows, op, mode, extra):
    o = {"hoodie.table.name": "t", "hoodie.datasource.write.recordkey.field": "id", "hoodie.datasource.write.partitionpath.field": "city", "hoodie.datasource.write.operation": op,
         "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.SimpleKeyGenerator", "hoodie.metadata.enable": "false",
         "hoodie.insert.shuffle.parallelism": "1", "hoodie.upsert.shuffle.parallelism": "1", **extra}
    spark.createDataFrame(rows, "id string, ts long, val string, Op string, city string").coalesce(1).write.format("hudi").options(**o).mode(mode).save(p)
def show(p):
    try: return sorted("/".join(str(x) for x in r) for r in spark.read.format("hudi").load(p).select("id", "ts", "val", "Op").collect())
    except Exception as e: return "ERR " + str(e).splitlines()[0][:150]
def attempt(f):
    try: f(); return "OK"
    except Exception as e: return "ERR " + " ".join(l for l in str(e).splitlines() if "Exception" in l)[:260]
def why(f):
    try: f(); return "OK"
    except Exception as e: return "ERR " + (" ".join(l.strip() for l in str(e).splitlines() if "Ordering field" in l)[:200] or str(e)[:200])
n = 0
for ver, meta, payload in itertools.product(["8", "9"], [False, True], [None, P + "DefaultHoodieRecordPayload"]):
    for case, city in [("same partition", "sf"), ("moves", "ny")]:
        n += 1; p = f"{root}/n{n}"
        cfg = {"hoodie.write.table.version": ver, "hoodie.populate.meta.fields": str(meta).lower(), "hoodie.datasource.write.precombine.field": "ts", "hoodie.write.auto.upgrade": "false", "hoodie.index.type": "GLOBAL_SIMPLE", "hoodie.simple.index.update.partition.path": "true"}
        cfg.update({"hoodie.datasource.write.payload.class": payload} if payload else {"hoodie.record.merge.mode": "EVENT_TIME_ORDERING"})
        first = why(lambda: write(p, [("a", 5, "a0", "I", "sf"), ("z", 1, "z0", "I", "ny")], "insert", "overwrite", cfg))
        mode = [l.strip() for l in open(p + "/.hoodie/hoodie.properties") if "merge.mode" in l] if first == "OK" else ""
        r = why(lambda: write(p, [("a", None, "a1", "I", city)], "upsert", "append", cfg)) if first == "OK" else "-"
        c = [f for f in os.listdir(p + "/.hoodie/timeline")] if first == "OK" else []
        print(f"P1698S v{ver} meta={meta} payload={(payload or 'mode only').split('.')[-1]} {mode} | null ordering, {case} | first {first} | {r} | {show(p)} | timeline {len(c)}")
