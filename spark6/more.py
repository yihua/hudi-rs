"""more.py <label>: the code blocks of three reports as written, then a few extra checks."""
import contextlib, io, json, pathlib, shutil, sys
from pyspark.sql import SparkSession
LABEL = sys.argv[1]
spark = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
     .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension").config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog").getOrCreate())
spark.sparkContext.setLogLevel("OFF")
from hudi import HudiReadOptions, HudiTable
def say(*a): print("MORE", *a, flush=True)
def one(f):
    try: return f()
    except BaseException as e: return "ERROR " + " ".join(l for l in str(e).splitlines() if "xception" in l or "rror" in l)[:260]
def ids(p, f=None): return one(lambda: sorted(r["id"] for b in HudiTable(p).read(HudiReadOptions(filters=f or [])) for r in b.to_pylist()))
def sp(p, w="true"): return one(lambda: sorted(r.id for r in spark.read.format("hudi").load(p).where(w).select("id").collect()))
for name, blocks in json.loads((pathlib.Path(__file__).parent / "blocks.json").read_text()).items():
    if (LABEL == "1.1.1") != name.startswith("C2"): continue
    say("== report:", name, "| spark", spark.version, LABEL); scope = {"spark": spark}
    for _, code in blocks:
        out = io.StringIO()
        try:
            with contextlib.redirect_stdout(out): exec(code, scope)
            say("   ok |", " / ".join(out.getvalue().split("\n")))
        except BaseException as e: say("  ", one(lambda: (_ for _ in ()).throw(e)))
    if name.startswith("C2"):
        p = "/tmp/timestamp_units"; say("   no filter: hudi-rs", ids(p), "spark", sp(p), "| spark with the filter", sp(p, "at >= timestamp'2024-01-01 00:00:00Z'"), "| exact old time", ids(p, [("at", "=", "2024-01-01T12:00:00Z")]))
    if name.startswith("C3"):
        p = "/tmp/boolean_marker"; say("   spark before compaction", sp(p)); shutil.copytree(p, p + "_d")
        say("   compact()", one(lambda: bool(HudiTable(p).compact().requested_time)), "then hudi-rs", ids(p), "spark", sp(p))
        say("   delete_keys", one(lambda: HudiTable(p + "_d").delete_keys(["a"]).num_deletes), "then hudi-rs", ids(p + "_d"), "spark", sp(p + "_d"))
        import pyarrow as pa
        c = "/tmp/marked_cow_d"; HudiTable.create(c, record_key="id", hudi_options={"hoodie.payload.delete.field": "op", "hoodie.payload.delete.marker": "D"}); HudiTable(c).append(pa.table({"id": ["a"], "op": ["I"]})); HudiTable(c).upsert(pa.table({"id": ["a"], "op": ["D"]}))
        say("   copy-on-write text marker: upsert", ids(c), "delete_keys", one(lambda: HudiTable(c).delete_keys(["a"]).num_deletes), ids(c))
    if name.startswith("C5"):
        p = "/tmp/encoded"; say("   workaround", ids(p, [("ts", "=", "1798243200000")]), "| spark", sp(p, "_hoodie_partition_path = '2026%2F12%2F26'"))
say("END", LABEL)
