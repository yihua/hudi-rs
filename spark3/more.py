"""more.py <new folder>: code blocks of five bug reports as written (/tmp), then three suspected bugs on tables made by Spark."""
import contextlib, glob, io, json, os, pathlib, sys, traceback
from datetime import datetime
import pyarrow as pa, pyarrow.parquet as pq
from hudi import HudiReadOptions, HudiTable
from pyspark.sql import SparkSession
OUT = sys.argv[1]; os.makedirs(OUT)
spark = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2").config("spark.sql.session.timeZone", "UTC")
     .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer").config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
     .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog").config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
     .config("spark.sql.warehouse.dir", OUT + "/warehouse").config("spark.sql.catalogImplementation", "in-memory").getOrCreate())
spark.sparkContext.setLogLevel("OFF")
def say(*a): print("MORE", *a, flush=True)
def one(e): return "ERROR " + type(e).__name__ + ": " + " ".join(str(e).split())[:420]
def attempt(f):
    try: return f()
    except BaseException as e: return one(e)
for name, blocks in json.loads((pathlib.Path(__file__).parent / "blocks.json").read_text()).items():
    say("== report:", name); scope = {"spark": spark}
    for kind, code in blocks:
        out = io.StringIO()
        try:
            if kind == "sql":
                for q in filter(None, (x.strip() for x in code.split(";"))): spark.sql(q).collect()
            else:
                with contextlib.redirect_stdout(out): exec(code, scope)
            say("  ", kind, "ok |", " / ".join(out.getvalue().split("\n")))
        except BaseException as e: say("  ", kind, " / ".join(out.getvalue().split("\n")), one(e))
    spark.sql("reset")
def df(path, conf={}):
    r = spark.read.format("hudi")
    for k, v in conf.items(): r = r.option(k, v)
    return r.load(path)
def ids(path, filters=None, options=None): return attempt(lambda: sorted(r["id"] for b in HudiTable(path, options).read(HudiReadOptions(filters=filters or [])) for r in b.to_pylist()))
def write(path, rows, schema, mode, conf, op="upsert"):
    o = {"hoodie.table.name": "t", "hoodie.datasource.write.recordkey.field": "id", "hoodie.datasource.write.operation": op, **conf}
    spark.createDataFrame(rows, schema).coalesce(1).write.format("hudi").options(**o).mode(mode).save(path)
def props(path, *keys): return [l.strip() for l in open(path + "/.hoodie/hoodie.properties") if any(k in l for k in keys)]

def timestamp_units():
    """Old data files in milliseconds, table schema in microseconds, and the other way round."""
    O = "hoodie.write.timestamp.logical.type.overrides"; W = "hoodie.parquet.outputtimestamptype"; NO = {"hoodie.metadata.index.column.stats.enable": "false", "hoodie.metadata.index.partition.stats.enable": "false"}
    old, new = datetime(2024, 1, 1, 12), datetime(2026, 1, 1, 12)
    for v in ("6", "9"):
        for label, first, second, op in (("control", {}, {}, "bulk_insert"), ("files in millis, bulk insert", {W: "TIMESTAMP_MILLIS"}, {W: "TIMESTAMP_MICROS"}, "bulk_insert"), ("files in millis, insert", {W: "TIMESTAMP_MILLIS"}, {W: "TIMESTAMP_MICROS"}, "insert"),
                                         ("override millis then micros", {O: "at:timestamp-millis"}, {O: "at:timestamp-micros"}, "insert"), ("override micros then millis", {O: "at:timestamp-micros"}, {O: "at:timestamp-millis"}, "insert")):
            path = f"{OUT}/units_{v}_{label.replace(' ', '_').replace(',', '')}"; say("== timestamp units, version", v, "|", label); base = {"hoodie.write.table.version": v, **NO, **({"hoodie.write.auto.upgrade": "false"} if v == "6" else {}), "hoodie.parquet.small.file.limit": "0"}
            try: write(path, [("old", old)], "id string, at timestamp", "overwrite", {**base, **first}, op); write(path, [("new", new)], "id string, at timestamp", "append", {**base, **second}, op)
            except BaseException as e: say("   write", one(e)); continue
            for f in sorted(glob.glob(path + "/*.parquet"), key=os.path.getmtime): m = pq.ParquetFile(f); say("   file", m.schema_arrow.field("at").type, "raw logical", str(m.schema.column(m.schema_arrow.names.index("at")).logical_type)[:90])
            say("   table type", attempt(lambda: HudiTable(path).get_schema().field("at").type), "| all rows", ids(path), "| spark", attempt(lambda: sorted((r.id, str(r["at"])) for r in df(path).select("id", "at").collect())))
            for o, val, want in ((">=", "2024-01-01T00:00:00Z", ["new", "old"]), ("<", "2025-01-01T00:00:00Z", ["old"]), (">", "2025-01-01T00:00:00Z", ["new"]), ("=", "2024-01-01T12:00:00Z", ["old"])):
                sp = attempt(lambda: sorted(r.id for r in df(path).where(f"at {o} timestamp'{val}'").select("id").collect())); got = ids(path, [("at", o, val)])
                say(f"   at {o} {val}: spark {sp}, hudi-rs {got}", "" if got == want else "  <-- expected " + str(want))

def boolean_marker():
    for kind in ("COPY_ON_WRITE", "MERGE_ON_READ"):
        for col, typ, live, dead, mark in (("removed", "boolean", False, True, "true"), ("removed", "string", "no", "yes", "yes"), ("removed", "int", 0, 1, "1")):
            path = f"{OUT}/marker_{kind}_{typ}"; say("== delete marker column,", kind, typ)
            conf = {"hoodie.datasource.write.table.type": kind, "hoodie.record.merge.mode": "COMMIT_TIME_ORDERING", "hoodie.payload.delete.field": col, "hoodie.payload.delete.marker": mark, "hoodie.metadata.enable": "false", "hoodie.index.type": "SIMPLE"}
            write(path, [("a", live), ("b", live)], f"id string, {col} {typ}", "overwrite", conf, "insert"); copy = path + "_rs"
            import shutil; shutil.copytree(path, copy); at = {"boolean": pa.bool_(), "string": pa.string(), "int": pa.int32()}[typ]
            say("   stored", props(path, "payload.delete", "merge.mode"))
            say("   spark upsert:", attempt(lambda: write(path, [("a", dead)], f"id string, {col} {typ}", "append", conf)), "spark reads", attempt(lambda: sorted(r.id for r in df(path).collect())), "hudi-rs reads", ids(path))
            say("   hudi-rs upsert:", attempt(lambda: bool(HudiTable(copy).upsert(pa.table({"id": ["a"], col: pa.array([dead], at)})))), "spark reads", attempt(lambda: sorted(r.id for r in df(copy).collect())), "hudi-rs reads", ids(copy))

def encoded_partition():
    for enc in ("false", "true"):
        path = f"{OUT}/encoded_{enc}"; say("== timestamp key generator, url encoding", enc)
        write(path, [("a", 1798243200000), ("b", 1798329600000)], "id string, ts long", "overwrite", {"hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.TimestampBasedKeyGenerator", "hoodie.datasource.write.partitionpath.field": "ts",
              "hoodie.datasource.write.partitionpath.urlencode": enc, "hoodie.keygen.timebased.timestamp.type": "EPOCHMILLISECONDS", "hoodie.keygen.timebased.output.dateformat": "yyyy/MM/dd", "hoodie.keygen.timebased.timezone": "UTC"}, "insert")
        stored = sorted((r["id"], r["_hoodie_partition_path"]) for b in HudiTable(path).read() for r in b.to_pylist()); say("   stored paths", stored)
        for id, p in stored: say(f"   _hoodie_partition_path = '{p}': spark", attempt(lambda: sorted(r.id for r in df(path).where(f"_hoodie_partition_path = '{p}'").select("id").collect())), "hudi-rs", ids(path, [("_hoodie_partition_path", "=", p)]), "expected", [id])
        say("   hudi-rs without metadata table", ids(path, [("_hoodie_partition_path", "=", stored[0][1])], {"hoodie.metadata.enable": "false"}), "| filter on ts", ids(path, [("ts", "=", "1798243200000")]))

for f in (timestamp_units, boolean_marker, encoded_partition):
    try: f()
    except BaseException as e: say("!!", f.__name__, one(e)); traceback.print_exc()
say("END")
