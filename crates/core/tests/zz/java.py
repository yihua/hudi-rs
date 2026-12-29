"""java.py <out dir> <label>: J4 deleted row back, J5 custom key generator filter, J6 count after a type change."""
import os, sys
from pyspark.sql import SparkSession
out, label = sys.argv[1:3]
s = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer").config("spark.sql.session.timeZone", "UTC")
  .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension").config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
  .config("spark.sql.catalogImplementation", "in-memory").config("spark.sql.warehouse.dir", out + "/wh").config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar").config("spark.sql.shuffle.partitions", "2").getOrCreate())
s.sparkContext.setLogLevel("OFF")
P = lambda *a: print("PJ", label, *a, flush=True)
def go(f):
    try: return f()
    except Exception as e: return "FAIL " + " / ".join(([l.strip()[:230] for l in str(e).split("\n") if "Caused by" in l] or [str(e)[:230]])[-2:])
V = (8, 9) if label.startswith("1.2") else (8, 9, 10)
base = {"hoodie.table.name": "t", "hoodie.upsert.shuffle.parallelism": "1", "hoodie.datasource.write.recordkey.field": "id"}
def save(df, p, mode, o): df.coalesce(1).write.format("hudi").options(**base, **o).mode(mode).save(p)

# J4: stored 7, a delete with ordering value 0 (int), then 5 in separate upserts. Control: a delete with 8.
ri = {"hoodie.metadata.enable": "true", "hoodie.metadata.record.index.enable": "true", "hoodie.metadata.global.record.level.index.enable": "true", "hoodie.index.type": "RECORD_INDEX"}
for v in V:
    for tt in ("COPY_ON_WRITE", "MERGE_ON_READ"):
        for ix, extra in (("default index", {}), ("record index", ri)):
            for d in (0, 8):
                p = f"{out}/j4_{v}_{tt}_{ix[:3]}_{d}"; seen = []
                def run():
                    for i, (ts, val, dele) in enumerate([(7, "stored", False), (d, "delete", True), (5, "late", False)]):
                        rows = [("k", ts, val, dele)] + ([("other", 7, "other", False)] if i == 0 else [])
                        save(s.createDataFrame(rows, "id string, ts int, v string, _hoodie_is_deleted boolean"), p, "append" if i else "overwrite",
                             {"hoodie.datasource.write.table.type": tt, "hoodie.datasource.write.partitionpath.field": "", "hoodie.datasource.write.precombine.field": "ts", "hoodie.write.table.version": str(v),
                              "hoodie.write.record.merge.mode": "EVENT_TIME_ORDERING", "hoodie.datasource.write.operation": "upsert" if i else "insert", **extra})
                        seen.append([r.v for r in s.read.format("hudi").load(p).where("id = 'k'").select("v").collect()])
                    return "ok"
                r = go(run); P("J4", f"v{v}", tt, ix, f"stored 7, delete {d}, then 5 | rows after each: {seen} | {r}")

# J5: CustomKeyGenerator region:SIMPLE,ems:TIMESTAMP
rows = [("a", "us", 1704844800000), ("b", "eu", 1740009600000), ("c", "us", 1740096000000)]
for v in ((6,) + V):
    p = f"{out}/j5_{v}"
    r = go(lambda: save(s.createDataFrame(rows, "id string, region string, ems bigint"), p, "overwrite", {"hoodie.datasource.write.partitionpath.field": "region:SIMPLE,ems:TIMESTAMP", "hoodie.write.table.version": str(v),
        "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.CustomKeyGenerator", "hoodie.keygen.timebased.timestamp.type": "EPOCHMILLISECONDS", "hoodie.keygen.timebased.output.dateformat": "yyyyMMdd",
        "hoodie.keygen.timebased.timezone": "UTC", "hoodie.datasource.write.operation": "insert"}) or "written")
    P("J5", f"v{v}", r, "| all rows", go(lambda: sorted((x.id, x.ems) for x in s.read.format("hudi").load(p).select("id", "ems").collect())))
    for w, want in (("ems = 1704844800000", "a"), ("ems > 1704844800000", "bc"), ("ems >= 1740009600000", "bc"), ("ems < 1740009600000", "a"), ("ems IN (1704844800000)", "a"), ("region = 'us'", "ac")):
        P("J5", f"v{v}", w, "| want", list(want), "| got", go(lambda: sorted(x.id for x in s.read.format("hudi").load(p).where(w).select("id").collect())))

# J6: count() on a partitioned copy-on-write table after ALTER TABLE with schema-on-read
s.sql("set hoodie.schema.on.read.enable=true")
for n, change in (("none", None), ("long", "alter column v type bigint"), ("addcol", "add columns (n string)")):
    for part in (True, False):
        t = f"j6_{n}_{'part' if part else 'flat'}"
        def run():
            s.sql(f"create table {t} (id string, v int, city string) using hudi tblproperties (type='cow', primaryKey='id') {'partitioned by (city)' if part else ''} location '{out}/{t}'")
            s.sql(f"insert into {t} select 'a', 2, 'nyc'")
            if change: s.sql(f"alter table {t} {change}")
            return "ok"
        r = go(run); P("J6", t, r, "| rows", go(lambda: [tuple(str(c) for c in x) for x in s.sql(f"select id, v from {t}").collect()]), "| count", go(lambda: s.sql(f"select id from {t}").count()), "| count(*)", go(lambda: s.sql(f"select count(*) from {t}").collect()[0][0]))
P("Spark", s.version)
