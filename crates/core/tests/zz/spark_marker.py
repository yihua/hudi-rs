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
KINDS = {
    "AWS DMS payload": {"hoodie.datasource.write.payload.class": P + "AWSDmsAvroPayload"},
    "commit-time mode, marker set": {"hoodie.record.merge.mode": "COMMIT_TIME_ORDERING", "hoodie.payload.delete.field": "Op", "hoodie.payload.delete.marker": "D"},
    "commit-time mode, no marker": {"hoodie.record.merge.mode": "COMMIT_TIME_ORDERING"},
    "event-time payload, marker set": {"hoodie.datasource.write.payload.class": P + "DefaultHoodieRecordPayload", "hoodie.payload.delete.field": "Op", "hoodie.payload.delete.marker": "D"},
}
def write(p, rows, op, mode, extra):
    o = {"hoodie.table.name": "t", "hoodie.datasource.write.recordkey.field": "id", "hoodie.datasource.write.partitionpath.field": "city", "hoodie.datasource.write.operation": op,
         "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.SimpleKeyGenerator", "hoodie.index.type": "SIMPLE", "hoodie.metadata.enable": "false",
         "hoodie.insert.shuffle.parallelism": "1", "hoodie.upsert.shuffle.parallelism": "1", **extra}
    spark.createDataFrame(rows, "id string, ts long, val string, Op string, city string").coalesce(1).write.format("hudi").options(**o).mode(mode).save(p)
def show(p):
    try: return sorted("/".join(str(x) for x in r) for r in spark.read.format("hudi").load(p).select("id", "ts", "val", "Op").collect())
    except Exception as e: return "ERR " + str(e).splitlines()[0][:150]
def attempt(f):
    try: f(); return "OK"
    except Exception as e: return "ERR " + " ".join(l for l in str(e).splitlines() if "Exception" in l)[:260]
n = 0
for ver, meta, (kind, extra), tt in itertools.product(["8", "9"], [False, True], KINDS.items(), ["COPY_ON_WRITE", "MERGE_ON_READ"]):
    if tt == "MERGE_ON_READ" and not meta: continue
    n += 1; p = f"{root}/t{n}"
    cfg = {**extra, "hoodie.write.table.version": ver, "hoodie.populate.meta.fields": str(meta).lower(), "hoodie.datasource.write.table.type": tt, "hoodie.write.auto.upgrade": "false"}
    if "event" in kind or "DMS" in kind: cfg["hoodie.datasource.write.precombine.field"] = "ts"
    head = f"P1698S v{ver} meta={meta} {tt} | {kind}"
    first = attempt(lambda: write(p, [("a", 10, "a0", "I", "sf"), ("b", 10, "b0", "I", "sf")], "insert", "overwrite", cfg))
    if first != "OK": print(head, "| first write", first); continue
    keep = ("merge", "payload", "populate", "table.version", "ordering", "precombine")
    print(head, "| props", " ".join(l.strip() for l in sorted(open(p + "/.hoodie/hoodie.properties")) if any(k in l for k in keep) and not l.startswith("#")))
    c = p + "_rs"; shutil.copytree(p, c)
    e = {k: v for k, v in os.environ.items() if not k.startswith("PY")}
    rs = subprocess.run([sys.executable, "-I", __file__, root, c], capture_output=True, text=True, env=e); rs = (rs.stdout.strip() or rs.stderr.strip()[-200:]).replace("\n", " ")
    sp = attempt(lambda: write(p, [("a", 20, "a1", "D", "sf")], "upsert", "append", cfg))
    print(head, f"| Spark upsert with Op=D: {sp} {show(p)} | hudi-rs main: {rs} {show(c)}")
