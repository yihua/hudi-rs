"""Writes by hudi-rs after Spark changed a column's type, and filtered Spark reads after them."""
import json, os, subprocess, sys, traceback
from importlib.metadata import version
from pyspark.sql import SparkSession

OUT, OLD, MAIN = sys.argv[1], sys.argv[2], sys.argv[3]
s = (SparkSession.builder.master("local[4]").config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
     .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
     .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
     .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
     .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
     .config("spark.sql.warehouse.dir", OUT + "/warehouse").config("spark.sql.catalogImplementation", "in-memory").getOrCreate())
s.sparkContext.setLogLevel("ERROR")
for k in ("enable", "index.column.stats.enable", "index.partition.stats.enable"): s.sql(f"set hoodie.metadata.{k}=true")
s.sql("set hoodie.schema.on.read.enable=true"); s.sql("set hoodie.parquet.small.file.limit=0")


def say(*a): print("ROOT", *a, flush=True)


WRITE = """
import json, sys
import pyarrow as pa
from hudi import HudiTable
a = json.loads(sys.argv[1])
HudiTable(a["path"]).upsert(pa.table({"id": [r[0] for r in a["rows"]], "ts": pa.array([r[1] for r in a["rows"]], pa.int64()), "v": pa.array([r[2] for r in a["rows"]], pa.string()), "part": [r[3] for r in a["rows"]]}))
print(sum(b.num_rows for b in HudiTable(a["path"]).read()))
"""


def values(name, where, skipping):
    df = s.read.format("hudi").option("hoodie.metadata.enable", "true").option("hoodie.enable.data.skipping", skipping).option("hoodie.schema.on.read.enable", "true").load(f"{OUT}/{name}")
    return sorted(r.id for r in df.where(where).select("id").collect())


def case(name, writer, kind):
    path = f"{OUT}/{name}"; say("=====", name)
    try:
        s.sql(f"create table {name} (id string, ts bigint, v int, part string) using hudi tblproperties (primaryKey='id', preCombineField='ts', type='{kind}') partitioned by (part) location '{path}'")
        s.sql(f"insert into {name} values ('a', 1, 5, 'p0'), ('b', 1, 100, 'p0')"); s.sql(f"insert into {name} values ('c', 1, 30, 'p0')"); s.sql(f"insert into {name} values ('d', 1, 7, 'p1')")
        s.sql(f"alter table {name} alter column v type string")
        if writer == "spark": s.sql(f"insert into {name} values ('e', 2, 'zoo', 'p0')"); wrote = "ok"
        elif writer:
            r = subprocess.run([writer, "-c", WRITE, json.dumps(dict(path=path, rows=[("e", 2, "zoo", "p0")]))], capture_output=True, text=True)
            wrote = f"ok, hudi-rs reads {r.stdout.strip()} rows" if r.returncode == 0 else r.stderr.strip().splitlines()[-1][:260]
        else: wrote = "none"
        say("  write after the type change:", wrote)
        s.catalog.refreshTable(name)
        for where in ("v = '5'", "v = '100'", "v = '30'", "v = '7'", "v = 'zoo'", "v >= '5'", "v < '4'"):
            full = [None, None]
            for i, skipping in enumerate(("false", "true")):
                try: full[i] = values(name, where, skipping)
                except Exception as e: full[i] = "ERROR " + str(e).splitlines()[0][:160]
            say(f"  {where}: without skipping {full[0]}, with {full[1]} {'' if full[0] == full[1] else '  <-- DIFFERS'}")
        st = s.read.format("hudi").load(path + "/.hoodie/metadata").where("type = 6 and ColumnStatsMetadata.columnName = 'v'").select("ColumnStatsMetadata.fileName", "ColumnStatsMetadata.minValue", "ColumnStatsMetadata.maxValue", "ColumnStatsMetadata.isDeleted").collect()
        for r in st: say("  partition stats:", r.fileName, "|", {k: v for k, v in r.minValue.asDict(True).items() if v}, "|", {k: v for k, v in r.maxValue.asDict(True).items() if v}, "| deleted", r.isDeleted)
    except Exception as e: say(name, "ERROR", str(e)[:500]); traceback.print_exc()


say("hudi-rs under test", version("hudi"), "| Spark", s.version)
for kind in ("cow", "mor"):
    case(f"no_write_{kind}", None, kind)
    case(f"spark_write_{kind}", "spark", kind)
    case(f"main_write_{kind}", MAIN, kind)
    case(f"fix_write_{kind}", sys.executable, kind)
say("END")
