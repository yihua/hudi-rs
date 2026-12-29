"""steps.py <JVM zone or old>: the code blocks of two reports as written, then the same check for other marker types."""
import contextlib, io, json, os, pathlib, sys
LABEL = sys.argv[1]
def say(*a): print("STEP", LABEL, *a, flush=True)
def one(f):
    try: return f()
    except BaseException as e: return "ERROR " + " ".join(str(e).split())[:260]
blocks = json.loads((pathlib.Path(__file__).parent / "blocks.json").read_text())
def run(code, scope):
    out = io.StringIO()
    try:
        with contextlib.redirect_stdout(out): exec(code, scope)
        say("ok |", " / ".join(out.getvalue().split("\n")))
    except BaseException as e: say(one(lambda: (_ for _ in ()).throw(e)))
if LABEL == "old":
    run(blocks["folder"][1], {}); sys.exit()
from pyspark.sql import SparkSession
spark = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
     .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension").config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog").getOrCreate())
spark.sparkContext.setLogLevel("OFF")
from hudi import HudiReadOptions, HudiTable
import pyarrow as pa, datetime as dt
from decimal import Decimal
say("jvm zone", spark._jvm.java.util.TimeZone.getDefault().getID(), "session", spark.conf.get("spark.sql.session.timeZone"), "spark", spark.version)
def ids(p, f=None): return one(lambda: sorted(r["id"] for b in HudiTable(p).read(HudiReadOptions(filters=f or [])) for r in b.to_pylist()))
def sp(p, w="true"): return one(lambda: sorted(r.id for r in spark.read.format("hudi").load(p).where(w).select("id").collect()))
scope = {"spark": spark}
for code in blocks["folder"]: run(code, scope)
P = "/tmp/timestamp_folder"
say("folders", sorted(d for d in os.listdir(P) if d.startswith("ts")), "| no filter", ids(P), "| =12", ids(P, [("ts", "=", "2024-01-01T12:00:00Z")]))
for z in ["America/Los_Angeles", "UTC"]:
    spark.conf.set("spark.sql.session.timeZone", z); say("spark, session zone", z, sp(P, "ts > timestamp'2024-01-01 10:00:00Z'"), "| no filter", sp(P))
spark.sql("create table plain_folder (id string, ts timestamp) using hudi tblproperties (primaryKey = 'id') partitioned by (ts) location '/tmp/timestamp_folder_plain'")
spark.sql("insert into plain_folder values ('a', timestamp'2024-01-01 10:00:00.5Z'), ('b', timestamp'2024-01-01 10:00:00Z'), ('c', timestamp'2024-01-01 12:00:00Z')")
say("without url encoding", ids(P + "_plain", [("ts", ">", "2024-01-01T10:00:00Z")]))
if LABEL == "UTC":
    for code in blocks["marker"]: run(code, scope)
    M = "/tmp/decimal_marker"; say("decimal: spark", sp(M)); say("delete_keys", one(lambda: HudiTable(M).delete_keys(["a"]).num_deletes), ids(M), sp(M))
    d = dt.date
    cases = {"decimal(5,2)": (pa.decimal128(5, 2), Decimal("0.00"), Decimal("1.00"), "1.00"), "date": (pa.date32(), d(2024, 1, 1), d(1970, 1, 2), "1970-01-02"), "double": (pa.float64(), 0.0, 1.0, "1.0"), "float": (pa.float32(), 0.0, 1.0, "1.0"),
             "text": (pa.string(), "I", "D", "D"), "int": (pa.int32(), 0, 1, "1"), "bool": (pa.bool_(), False, True, "true")}
    for name, (t, keep, gone, marker) in cases.items():
        p = "/tmp/marker_" + name.split("(")[0]; opts = {"hoodie.payload.delete.field": "m", "hoodie.payload.delete.marker": marker}
        def go():
            HudiTable.create(p, record_key="id", table_type="mor", hudi_options=opts)
            HudiTable(p).append(pa.table({"id": ["a", "b"], "m": pa.array([keep, keep], t)})); HudiTable(p).upsert(pa.table({"id": ["a"], "m": pa.array([gone], t)})); return ids(p)
        say("marker", name, "hudi-rs", one(go), "spark", sp(p))
say("END")
