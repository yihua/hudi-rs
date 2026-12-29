"""more.py <new folder> <python with the other build>: a field added inside a struct, read by both builds."""
import json, os, pathlib, shutil, subprocess, sys
from pyspark.sql import SparkSession
OUT, OTHER = sys.argv[1:3]; os.makedirs(OUT)
spark = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2").config("spark.sql.session.timeZone", "UTC")
     .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer").config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
     .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog").config("spark.sql.warehouse.dir", OUT + "/warehouse").config("spark.sql.catalogImplementation", "in-memory").getOrCreate())
spark.sparkContext.setLogLevel("OFF")
def say(*a): print("MORE", *a, flush=True)
READ = """
import shutil, sys
import pyarrow as pa
from hudi import HudiQueryType, HudiReadOptions, HudiTable
p, col = sys.argv[1:3]
def one(name, f):
    try: print(name, f())
    except BaseException as e: print(name, "ERROR", " ".join(str(e).split())[-230:])
def rows(t, o=None): return sorted((r["id"], r["ts"], str(r[col])) for b in t.read(o) for r in b.to_pylist())
def copy(tag, f):
    c = p + tag; shutil.rmtree(c, ignore_errors=True); shutil.copytree(p, c); r = f(HudiTable(c)); return r, rows(HudiTable(c))
one("snapshot   ", lambda: rows(HudiTable(p)))
try: one("incremental", lambda: rows(HudiTable(p), HudiReadOptions().with_query_type(HudiQueryType.Incremental).with_start_timestamp("20200101000000000")))
except BaseException as e: print("incremental not run", e)
one("compact    ", lambda: copy("_c", lambda t: bool(t.compact().requested_time)))
def up(t):
    s = pa.schema(t.get_schema()) if not isinstance(t.get_schema(), pa.Schema) else t.get_schema(); f = s.field(col)
    return t.upsert(pa.table({"id": pa.array(["a"], s.field("id").type), "ts": pa.array([9], s.field("ts").type), col: pa.array([None], f.type)})).num_updates
one("upsert     ", lambda: copy("_u", up))
"""
def both(path, col):
    for b, py in (("main", sys.executable), ("other", OTHER)):
        r = subprocess.run([py, "-c", READ, path, col], capture_output=True, text=True)
        for l in r.stdout.splitlines() or [r.stderr[-300:]]: say("  ", b, "|", l)
for name, blocks in json.loads((pathlib.Path(__file__).parent / "blocks.json").read_text()).items():
    say("== report:", name)
    for kind, code in blocks[:-1]:
        if kind == "sql":
            for q in filter(None, (x.strip() for x in code.split(";"))): spark.sql(q).collect()
        else: exec(code, {"spark": spark})
    path, col = {"struct-field-added": ("/tmp/struct_field", "address"), "nested-timestamp": ("/tmp/nested_time", "event")}[name]
    say("   spark", sorted((r.id, r.ts, str(r[col])) for r in spark.read.format("hudi").load(path).collect())); both(path, col)
S = {"in a list": ("array(named_struct('c','x'))", "array(named_struct('c','y','z',1))"), "in a map": ("map('k', named_struct('c','x'))", "map('k', named_struct('c','y','z',1))"),
     "two levels down": ("named_struct('in', named_struct('c','x'))", "named_struct('in', named_struct('c','y','z',1))"), "in front": ("named_struct('c','x')", "named_struct('z',1,'c','y')")}
for v in ("8", "9"):
    for name, (old, new) in S.items():
        path = f"{OUT}/s_{v}_{name.replace(' ', '_')}"; say(f"== struct {name}, version {v}")
        def w(q, mode, op):
            o = {"hoodie.table.name": "t", "hoodie.datasource.write.recordkey.field": "id", "hoodie.datasource.write.precombine.field": "ts", "hoodie.datasource.write.table.type": "MERGE_ON_READ", "hoodie.datasource.write.operation": op, "hoodie.write.table.version": v, "hoodie.write.auto.upgrade": "false"}
            spark.sql(q).coalesce(1).write.format("hudi").options(**o).mode(mode).save(path)
        try:
            w(f"select 'a' as id, 1L as ts, {old} as s union all select 'b', 1L, {old}", "overwrite", "insert"); w(f"select 'a' as id, 2L as ts, {old} as s", "append", "upsert"); w(f"select 'b' as id, 2L as ts, {new} as s", "append", "upsert")
            say("   spark", sorted((r.id, r.ts, str(r.s)) for r in spark.read.format("hudi").load(path).collect()))
        except BaseException as e: say("   spark ERROR", " ".join(str(e).split())[:260]); continue
        both(path, "s")
say("END")
