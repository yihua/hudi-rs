# What Spark does when a stored row already has the custom delete marker and a partial update doesn't touch the marker column.
import itertools, sys
from pyspark.sql import SparkSession
root = sys.argv[1]
s = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
     .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension").config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
     .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar").getOrCreate())
s.sparkContext.setLogLevel("OFF")
def why(e): return "ERR " + (" / ".join(l.strip()[:200] for l in str(e).splitlines() if "Exception" in l or "Error" in l)[:400] or str(e)[:200])
def show(t):
    try: return str(sorted("/".join(str(x) for x in r) for r in s.sql(f"select id, ts, val, op, city from {t}").collect()))
    except Exception as e: return why(e)
M = "merge into {t} t using (select {src}) s on t.id = s.id and t.city = s.city when matched then update set {set}"
CASES = {
    "UPDATE val, stored D": ("D", "update {t} set val = 'upd' where id = 'a'"),
    "UPDATE op=D, stored I": ("I", "update {t} set op = 'D' where id = 'a'"),
    "MERGE set val, stored D, source op I": ("D", M.replace("{src}", "'a' id, 20L ts, 'm' val, 'I' op, 'sf' city").replace("{set}", "val = s.val, ts = s.ts")),
    "MERGE set val, stored I, source op D": ("I", M.replace("{src}", "'a' id, 20L ts, 'm' val, 'D' op, 'sf' city").replace("{set}", "val = s.val, ts = s.ts")),
    "MERGE set val and op=D, stored I": ("I", M.replace("{src}", "'a' id, 20L ts, 'm' val, 'D' op, 'sf' city").replace("{set}", "val = s.val, ts = s.ts, op = s.op")),
    "MERGE set val and op=I, stored D": ("D", M.replace("{src}", "'a' id, 20L ts, 'm' val, 'I' op, 'sf' city").replace("{set}", "val = s.val, ts = s.ts, op = s.op")),
}
n = 0
for tt, mode, meta, (name, (op, sql)) in itertools.product(["cow", "mor"], ["COMMIT_TIME_ORDERING", "EVENT_TIME_ORDERING"], ["true", "false"], CASES.items()):
    if tt == "mor" and meta == "false": continue
    n += 1; t = f"t{n}"; out = f"P46 {tt} {mode[:6]} meta={meta} | {name}"
    try:
        s.sql(f"""create table {t} (id string, ts bigint, val string, op string, city string) using hudi partitioned by (city) location '{root}/{t}'
          tblproperties (type='{tt}', primaryKey='id', {"preCombineField='ts'," if mode[0] == "E" else ""} 'hoodie.record.merge.mode'='{mode}', 'hoodie.populate.meta.fields'='{meta}',
          'hoodie.payload.delete.field'='op', 'hoodie.payload.delete.marker'='D', 'hoodie.metadata.enable'='false')""")
        s.sql("set hoodie.spark.sql.insert.into.operation=bulk_insert")
        s.sql(f"insert into {t} values ('a', 10, 'a0', '{op}', 'sf'), ('b', 10, 'b0', 'I', 'sf')")
        before = show(t)
        try: s.sql(sql.format(t=t)); r = "OK"
        except Exception as e: r = why(e)
        print(out, "| stored", before, "|", r, show(t), flush=True)
    except Exception as e: print(out, "| SETUP", why(e), flush=True)
