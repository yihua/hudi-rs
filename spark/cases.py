"""cases.py <new folder> <python with another hudi build>: repeats known cases on main with Spark 4.1 and Hudi 1.2.1."""
import glob, json, math, os, shutil, subprocess, sys, traceback
from datetime import datetime
from importlib.metadata import version
import pyarrow as pa, pyarrow.parquet as pq
from hudi import HudiDataFusionDataSource, HudiQueryType, HudiReadOptions, HudiTable
from pyspark.sql import SparkSession
from pyspark.sql.types import *

OUT, OTHER = sys.argv[1], sys.argv[2]; os.makedirs(OUT)
s = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
     .config("spark.sql.session.timeZone", "UTC").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
     .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
     .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
     .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
     .config("spark.sql.warehouse.dir", OUT + "/warehouse").config("spark.sql.catalogImplementation", "in-memory").getOrCreate())
s.sparkContext.setLogLevel("OFF")
def say(*a): print("CASE", *a, flush=True)
def one(e): return f"{type(e).__name__}: {' '.join(str(e).split())[:330]}"
def attempt(f):
    try: return f()
    except BaseException as e: return "ERROR " + one(e)
def spark_write(path, rows, schema, op, mode, conf):
    o = {"hoodie.table.name": os.path.basename(path), "hoodie.datasource.write.recordkey.field": "id", "hoodie.datasource.write.operation": op, **conf}
    s.createDataFrame(rows, schema).coalesce(1).write.format("hudi").options(**o).mode(mode).save(path)
def instants(path):
    """Completed instants in either timeline layout."""
    new = f"{path}/.hoodie/timeline"
    if any("_" in f for f in os.listdir(new) if os.path.isfile(f"{new}/{f}")) if os.path.isdir(new) else False: return sorted(f.split("_")[1].split(".")[0] for f in os.listdir(new) if "_" in f and f.endswith("commit"))
    return sorted(f.split(".")[0] for f in os.listdir(f"{path}/.hoodie") if f.endswith("commit") and not f.startswith("."))
def ids(batches): return sorted(r["id"] for b in batches for r in b.to_pylist())
def on_copy(path, f):
    c = path + "_copy"; shutil.rmtree(c, ignore_errors=True); shutil.copytree(path, c); return attempt(lambda: f(c))
MOR = {"hoodie.datasource.write.table.type": "MERGE_ON_READ", "hoodie.datasource.write.partitionpath.field": "p", "hoodie.datasource.write.precombine.field": "ts"}


def show(path, column):
    fmt = lambda x: (x["id"], x["ts"], str(x[column]))
    say("  spark   ", attempt(lambda: sorted((r.id, r.ts, str(r[column])) for r in s.read.format("hudi").load(path).select("id", "ts", column).collect())))
    say("  hudi-rs ", attempt(lambda: sorted(fmt(x) for b in HudiTable(path).read() for x in b.to_pylist())))
    inc = HudiReadOptions().with_query_type(HudiQueryType.Incremental).with_start_timestamp(instants(path)[0])
    say("  hudi-rs incremental", attempt(lambda: sorted(fmt(x) for b in HudiTable(path).read(inc) for x in b.to_pylist())))
    say("  hudi-rs without the column", attempt(lambda: ids(HudiTable(path).read(HudiReadOptions(projection=["id", "ts"])))))


def nested_timestamp():
    t = lambda i: datetime(2026, 1, i, 3, 4, 5); T = TimestampType()
    kinds = {"plain": (T, t), "struct": (StructType([StructField("t", T)]), lambda i: (t(i),)), "list": (ArrayType(T), lambda i: [t(i)]), "map": (MapType(StringType(), T), lambda i: {"k": t(i)})}
    for v in ("6", "8", "9"):
        for k, (ty, val) in kinds.items():
            path = f"{OUT}/nested_v{v}_{k}"; say("== nested timestamp, version", v, k)
            sc = StructType([StructField("id", StringType()), StructField("p", StringType()), StructField("ts", LongType()), StructField("x", ty)])
            conf = {**MOR, "hoodie.write.table.version": v, **({"hoodie.write.auto.upgrade": "false"} if v == "6" else {})}
            spark_write(path, [("a", "g1", 1, val(1)), ("b", "g1", 1, val(2))], sc, "insert", "overwrite", conf); spark_write(path, [("b", "g1", 2, val(3))], sc, "upsert", "append", conf)
            show(path, "x")
            if v != "6":
                say("  compact on a copy", on_copy(path, lambda c: bool(HudiTable(c).compact().requested_time)))
                def ups(c): d = pa.Table.from_batches(HudiTable(c).read(HudiReadOptions(projection=["id", "p", "ts"]))); return d.num_rows
                say("  rows read on a copy without the column", on_copy(path, ups))


def struct_field():
    def sc(new): return StructType([StructField("id", StringType()), StructField("p", StringType()), StructField("ts", LongType()), StructField("s", StructType([StructField("a", IntegerType())] + ([StructField("b", IntegerType())] if new else [])))])
    for v in ("8", "9"):
        for k in ("control", "other_group", "same_group"):
            path = f"{OUT}/struct_v{v}_{k}"; conf = {**MOR, "hoodie.write.table.version": v}; say("== field added in a struct, version", v, k)
            spark_write(path, [("a", "g1", 1, (1,)), ("b", "g1", 1, (2,)), ("c", "g2", 1, (3,)), ("d", "g2", 1, (4,))], sc(False), "insert", "overwrite", conf)
            spark_write(path, [("b", "g1", 2, (20,))], sc(False), "upsert", "append", conf)
            rows = {"control": [("d", "g2", 3, (40,))], "other_group": [("d", "g2", 3, (40, 400))], "same_group": [("a", "g1", 3, (10, 100))]}[k]
            spark_write(path, rows, sc(k != "control"), "upsert", "append", conf)
            show(path, "s"); say("  compact on a copy", on_copy(path, lambda c: bool(HudiTable(c).compact().requested_time)))
            fields = [("a", pa.int32())] + ([("b", pa.int32())] if k != "control" else [])
            new = pa.table({"id": ["b"], "p": ["g1"], "ts": pa.array([9], pa.int64()), "s": pa.array([{"a": 9}], pa.struct(fields))})
            say("  upsert on a copy", on_copy(path, lambda c: HudiTable(c).upsert(new).num_updates))


def open_handle():
    S = "id string, part string, ts long, v long"
    for k, mdt, op in (("listing", "false", "upsert"), ("listing_overwrite", "false", "insert_overwrite"), ("mdt", "true", "upsert"), ("mdt_overwrite", "true", "insert_overwrite")):
        path = f"{OUT}/handle_{k}"; say("== open table, files replaced and cleaned:", k)
        conf = {"hoodie.datasource.write.precombine.field": "ts", "hoodie.datasource.write.partitionpath.field": "part", "hoodie.datasource.write.hive_style_partitioning": "true", "hoodie.metadata.enable": mdt,
                "hoodie.metadata.compact.max.delta.commits": "1", "hoodie.metadata.index.column.stats.enable": "false", "hoodie.metadata.index.partition.stats.enable": "false",
                "hoodie.clean.policy": "KEEP_LATEST_FILE_VERSIONS", "hoodie.clean.fileversions.retained": "1"}
        spark_write(path, [("a", "sf", 1, 10), ("b", "sf", 1, 20), ("c", "ny", 1, 30)], S, "insert", "overwrite", conf)
        opened, used = HudiTable(path), HudiTable(path); used.read(); old = glob.glob(f"{path}/part=sf/*.parquet")
        for i in range(2): spark_write(path, [("a", "sf", 2 + i, 100), ("b", "sf", 2 + i, 200)], S, op, "append", conf)
        say("  old files deleted", sum(not os.path.exists(f) for f in old), "of", len(old))
        for n, h in (("opened before, first read now", opened), ("opened and read before", used), ("opened now", HudiTable(path))): say("  ", n, attempt(lambda: ids(h.read())))


FILTERED = """
import json, sys
from hudi import HudiDataFusionDataSource, HudiReadOptions, HudiTable
path, column, filters = json.loads(sys.argv[1]); out = {}
def one(f):
    try: return f()
    except BaseException as e: return "ERROR " + " ".join(str(e).split())[:160]
for op, v in filters: out[f"{column} {op} {v}"] = one(lambda: sorted(r["id"] for b in HudiTable(path).read(HudiReadOptions(filters=[(column, op, v)])) for r in b.to_pylist()))
try:
    from datafusion import SessionContext
    for op, v in filters:
        c = SessionContext(); c.register_table("t", HudiDataFusionDataSource(path)); out[f"sql {column} {op} {v}"] = one(lambda: sorted(x for b in c.sql(f"select id from t where {column} {op} {v}").collect() for x in b.column(0).to_pylist()))
except BaseException as e: out["sql"] = "not run: " + str(e)[:120]
print(json.dumps(out))
"""
def filtered(python, path, column, filters):
    r = subprocess.run([python, "-c", FILTERED, json.dumps([path, column, filters])], capture_output=True, text=True)
    return json.loads(r.stdout.splitlines()[-1]) if r.returncode == 0 else {"ERROR": r.stderr[-300:]}


def zero_partition():
    F = [("=", "0.0"), ("=", "-0.0"), (">=", "0.0"), ("<=", "-0.0"), (">", "-0.0"), ("<", "0.0"), ("!=", "0.0")]
    for kind in ("COPY_ON_WRITE", "MERGE_ON_READ"):
        path = f"{OUT}/zero_{kind}"; say("== double partition column", kind)
        spark_write(path, [(1, -0.0), (2, 0.0), (3, 2.0), (4, -3.0)], "id bigint, p double", "upsert", "overwrite", {"hoodie.datasource.write.table.type": kind, "hoodie.datasource.write.partitionpath.field": "p", "hoodie.datasource.write.hive_style_partitioning": "true"})
        spark = {f"{o} {v}": attempt(lambda: sorted(r.id for r in s.read.format("hudi").load(path).where(f"p {o} {v}D").select("id").collect())) for o, v in F}
        builds = {"main": filtered(sys.executable, path, "p", F), "other": filtered(OTHER, path, "p", F)}
        say("  folders", sorted(d for d in os.listdir(path) if d.startswith("p=")))
        stored = {f.split("/")[-2]: [(r["id"], r["p"].hex(), math.copysign(1, r["p"])) for r in pq.ParquetFile(f).read(columns=["id", "p"]).to_pylist()] for f in glob.glob(path + "/p=*/*.parquet")}
        say("  raw values in the files", stored); say("  raw values Spark returns", sorted((r.id, r.p.hex()) for r in s.read.format("hudi").load(path).select("id", "p").collect()))
        for o, v in F: say(f"  p {o} {v}: spark {spark[f'{o} {v}']}", {b: [r.get(f"p {o} {v}"), r.get(f"sql p {o} {v}")] for b, r in builds.items()})
        for b, r in builds.items():
            for k in ("sql", "ERROR"):
                if k in r: say("  ", b, k, r[k])


def custom_key_generator():
    for v in ("6", "8", "9"):
        path = f"{OUT}/keygen_v{v}"; say("== custom key generator, version", v)
        spark_write(path, [("a", "us", 1704844800000), ("b", "eu", 1740009600000), ("c", "us", 1740096000000)], "id string, region string, ems long", "insert", "overwrite",
                    {"hoodie.write.table.version": v, "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.CustomKeyGenerator", "hoodie.datasource.write.partitionpath.field": "region:SIMPLE,ems:TIMESTAMP",
                     "hoodie.keygen.timebased.timestamp.type": "EPOCHMILLISECONDS", "hoodie.keygen.timebased.output.dateformat": "yyyyMMdd", "hoodie.keygen.timebased.timezone": "UTC", **({"hoodie.write.auto.upgrade": "false"} if v == "6" else {})})
        say("  ", [l.strip() for l in open(path + "/.hoodie/hoodie.properties") if l.startswith(("hoodie.table.version", "hoodie.table.partition.fields"))])
        got = filtered(sys.executable, path, "ems", [("=", "1704844800000"), (">", "1704844800000"), (">=", "1740009600000"), ("<", "1740009600000")])
        for k, want in (("ems = 1704844800000", "a"), ("ems > 1704844800000", "bc"), ("ems >= 1740009600000", "bc"), ("ems < 1740009600000", "a")): say("  ", k, "expected", list(want), "got", got.get(k), "sql", got.get("sql " + k))


def schema_on_read():
    for on in ("false", "true"):
        name = f"evolve_{on}"; path = f"{OUT}/{name}"; say("== column added in Spark, hoodie.schema.on.read.enable =", on)
        s.sql(f"create table {name} (id string, v int) using hudi tblproperties (primaryKey='id') location '{path}'"); s.sql(f"insert into {name} values ('a', 1)")
        s.sql(f"set hoodie.schema.on.read.enable={on}"); s.sql(f"alter table {name} add columns (n string)"); s.sql("reset hoodie.schema.on.read.enable")
        new = pa.table({"id": ["b"], "v": pa.array([2], pa.int32()), "n": ["x"]})
        for verb in ("append", "upsert"): say("  ", verb, "on a copy", on_copy(path, lambda c: (getattr(HudiTable(c), verb)(new), ids(HudiTable(c).read()))[1]))
        say("   read", attempt(lambda: ids(HudiTable(path).read())))


def secondary_index():
    for kind in ("cow", "mor"):
        name = f"idx_{kind}"; path = f"{OUT}/{name}"; say("== CREATE INDEX on a string column", kind)
        HudiTable.create(path, record_key="id", ordering_fields="ts", table_name=name, table_type=kind)
        HudiTable(path).append(pa.table({"id": ["a"], "ts": pa.array([1], pa.int64()), "s": ["x"]}))
        s.sql(f"create table {name} using hudi location '{path}'"); say("   create index", attempt(lambda: s.sql(f"create index s_idx on {name} (s)").collect()))
        say("   insert", attempt(lambda: s.sql(f"insert into {name} (id, ts, s) values ('b', 1, 'y')").collect())); say("   read", attempt(lambda: ids(HudiTable(path).read())))
        say("   drop index", attempt(lambda: s.sql(f"drop index s_idx on {name}").collect())); say("   insert after it", attempt(lambda: s.sql(f"insert into {name} (id, ts, s) values ('c', 1, 'z')").collect()))


say("hudi", version("hudi"), "| Spark", s.version)
for f in (nested_timestamp, struct_field, open_handle, zero_partition, custom_key_generator, schema_on_read, secondary_index):
    try: f()
    except BaseException as e: say("!!", f.__name__, "stopped:", one(e)); traceback.print_exc()
say("END")
