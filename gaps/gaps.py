"""gaps.py <Hudi version>: filters on timestamp columns against stats in the metadata table, hudi-rs main beside Spark."""
import glob, os, sys
from datetime import datetime, timezone
import pyarrow as pa, pyarrow.parquet as pq
from pyspark.sql import SparkSession
V = sys.argv[1]
def say(*a): print("GAP", V, *a, flush=True)
def one(f):
    try: return f()
    except BaseException as e: return "ERROR " + " ".join(str(e).split())[:260]
spark = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer").config("spark.sql.session.timeZone", "UTC")
     .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension").config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog").getOrCreate())
spark.sparkContext.setLogLevel("OFF")
from hudi import HudiReadOptions, HudiTable
def rs(p, f=None): return one(lambda: sum(b.num_rows for b in HudiTable(p).read(HudiReadOptions(filters=f or []))))
def sp(p, w="true", **o): return one(lambda: spark.read.format("hudi").options(**o).load(p).where(w).count())
def props(p): return sorted(l.strip() for l in open(p + "/.hoodie/hoodie.properties") if "version" in l or "metadata.partitions=" in l)
def units(p, c):
    out = set()
    for f in glob.glob(p + "/**/*.parquet", recursive=True):
        if "/.hoodie/" in f: continue
        s = pq.read_schema(f); out.add(str(s.field(c).type) if c in s.names else "none")
    return sorted(out)
def compare(p, c, t):
    for op in [">", ">=", "<", "<=", "="]:
        s = sp(p, f"{c} {op} timestamp'{t}'"); n = sp(p, f"{c} {op} timestamp'{t}'", **{"hoodie.enable.data.skipping": "false"})
        r = rs(p, [(c, op, t.replace(" ", "T"))]); say("  ", c, op, t, "| hudi-rs", r, "| spark", s, "| spark without skipping", n, "" if r == n else "  <<< DIFFERENT")
# Tables from Java's own tests: created at version 6 by 0.15.0, then upgraded.
for v in [6, 8, 9]:
    for d in glob.glob(f"t/v{v}/**/.hoodie/hoodie.properties", recursive=True):
        p = os.path.abspath(d.split("/.hoodie/")[0])
        if "/.hoodie" in p: continue
        say("java test table", v, props(p), "files", units(p, "ts_millis"), units(p, "ts_micros"), "| table", one(lambda: str(HudiTable(p).get_schema().field("ts_millis").type)), "| rows", rs(p), sp(p))
        compare(p, "ts_millis", "2020-01-01 00:00:00Z"); compare(p, "ts_micros", "2020-06-01 12:00:00Z")
# hudi-rs writes milliseconds without a metadata table, Spark appends microseconds and builds the stats.
at = lambda y: datetime(y, 1, 1, 12, tzinfo=timezone.utc)
for version in [8, 9]:
    for stats in ["true", "false"]:
        p = f"/tmp/units_{V}_{version}_{stats}"
        def make():
            HudiTable.create(p, record_key="id", table_name="units", table_version=version, metadata_table_enabled=False)
            HudiTable(p).append(pa.table({"id": ["old"], "at": pa.array([at(2024)], pa.timestamp("ms", "UTC"))}))
            o = {"hoodie.table.name": "units", "hoodie.datasource.write.recordkey.field": "id", "hoodie.datasource.write.operation": "insert", "hoodie.write.table.version": str(version), "hoodie.write.auto.upgrade": "false",
                 "hoodie.metadata.enable": "true", "hoodie.metadata.index.column.stats.enable": stats, "hoodie.parquet.small.file.limit": "0"}
            spark.sql("select 'new' as id, timestamp'2026-01-01 12:00:00Z' as at").write.format("hudi").options(**o).mode("append").save(p); return "written"
        say("own table, version", version, "stats", stats, one(make))
        if not os.path.exists(p): continue
        say("  ", props(p), "files", units(p, "at"), "| table", one(lambda: str(HudiTable(p).get_schema().field("at").type)), "| rows", rs(p), sp(p))
        compare(p, "at", "2024-01-01 00:00:00Z"); compare(p, "at", "2024-01-01 12:00:00Z")
say("END")
