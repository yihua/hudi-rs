"""Filters on timestamp columns against stats in the metadata table: hudi-rs main beside Spark."""
from common import *
import glob
from datetime import datetime, timezone
import pyarrow as pa, pyarrow.parquet as pq
from hudi import HudiReadOptions, HudiTable
def say(*a): print("GAP", V, *a, flush=True)
def rs(p, f=None): return one(lambda: sum(b.num_rows for b in HudiTable(p).read(HudiReadOptions(filters=f or []))))
def sp(p, w="true", **o): return one(lambda: spark.read.format("hudi").options(**o).load(p).where(w).count())
def props(p): return sorted(l.strip().replace("hoodie.", "") for l in open(p + "/.hoodie/hoodie.properties") if "table.version" in l or "initial.version" in l or "metadata.partitions=" in l)
def units(p, c): return sorted(str(pq.read_schema(f).field(c).type) for f in glob.glob(p + "/**/*.parquet", recursive=True) if "/.hoodie/" not in f)
def compare(p, c, t):
    for op in [">", ">=", "<", "<=", "="]:
        n = sp(p, f"{c} {op} timestamp'{t}'", **{"hoodie.enable.data.skipping": "false"}); s = sp(p, f"{c} {op} timestamp'{t}'"); r = rs(p, [(c, op, t.replace(" ", "T"))])
        say("  ", c, op, t, "| hudi-rs", r, "| spark", s, "| spark without skipping", n, "" if r == n else "  <<< DIFFERENT")
def state(p, c): say("  ", props(p), "files", units(p, c), "| table", one(lambda: str(HudiTable(p).get_schema().field(c).type)), "| rows", rs(p), sp(p))
at = lambda y: datetime(y, 1, 1, 12, tzinfo=timezone.utc)
for version in [8, 9]:
    for stats in ["true", "false"]:
        p = f"/tmp/units_{V}_{version}_{stats}"
        def make():
            HudiTable.create(p, record_key="id", partition_by="p", table_name="units", table_version=version, metadata_table_enabled=False)
            HudiTable(p).append(pa.table({"id": ["old"], "at": pa.array([at(2024)], pa.timestamp("ms", "UTC")), "p": ["x"]}))
            o = {"hoodie.table.name": "units", "hoodie.datasource.write.recordkey.field": "id", "hoodie.datasource.write.partitionpath.field": "p", "hoodie.datasource.write.operation": "insert", "hoodie.write.table.version": str(version), "hoodie.write.auto.upgrade": "false",
                 "hoodie.metadata.enable": "true", "hoodie.metadata.index.column.stats.enable": stats, "hoodie.parquet.small.file.limit": "0"}
            spark.sql("select 'new' as id, timestamp'2026-01-01 12:00:00Z' as at, 'x' as p").write.format("hudi").options(**o).mode("append").save(p); return "written"
        say("own table, version", version, "stats", stats, one(make)); state(p, "at"); compare(p, "at", "2024-01-01 00:00:00Z"); compare(p, "at", "2024-01-01 12:00:00Z")
for v in [6, 8, 9]:
    p = next(os.path.abspath(d.split("/.hoodie/")[0]) for d in glob.glob(f"t/v{v}/**/.hoodie/hoodie.properties", recursive=True) if "/metadata/" not in d)
    def rebuild():
        f = spark.read.format("hudi").load(p).groupBy("_hoodie_file_name").count().orderBy("count", ascending=False).first()[0]
        keys = [r[0] for r in spark.read.format("hudi").load(p).where(f"_hoodie_file_name = '{f}'").select("_hoodie_record_key").limit(2).collect()]
        spark.sql(f"create table v{v}_{V.replace('.', '')} using hudi location '{p}'")
        for key, on in zip(keys, ["false", "true"]):
            for k, x in {"hoodie.metadata.enable": on, "hoodie.metadata.index.column.stats.enable": on, "hoodie.write.table.version": "9"}.items(): spark.conf.set(k, x)
            spark.sql(f"delete from v{v}_{V.replace('.', '')} where _row_key = '{key}'")
        return "metadata table rebuilt by two deletes"
    say("java test table", v, one(rebuild))
    for k in ["hoodie.metadata.enable", "hoodie.metadata.index.column.stats.enable", "hoodie.write.table.version"]: spark.conf.unset(k)
    state(p, "ts_millis"); compare(p, "ts_millis", "2020-01-01 00:00:00Z"); compare(p, "ts_micros", "2020-06-01 12:00:00Z")
say("END")
