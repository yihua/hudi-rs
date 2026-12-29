import sys, os, glob, json
from pyspark.sql import SparkSession
s = (SparkSession.builder.master("local[2]").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
  .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
  .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog").config("spark.sql.catalogImplementation", "in-memory")
  .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar").config("spark.ui.enabled", "false").getOrCreate())
s.sparkContext.setLogLevel("OFF"); out = sys.argv[1]
s.sql("set hoodie.schema.on.read.enable=true")
def why(e): return "FAIL " + " / ".join([l.strip()[:300] for l in str(e).split("\n") if "Caused by" in l or "Exception" in l or "Error" in l][:3] or [str(e)[:300]])
def go(f):
    try: return f()
    except Exception as e: return why(e)
def read(t):
    r = []
    for vec in ("true", "false"):
        s.sql(f"set spark.sql.parquet.enableVectorizedReader={vec}")
        r.append(f"vectorized {vec}: " + str(go(lambda: sorted("|".join("null" if v is None else str(v) for v in x) for x in s.sql(f"select id, d from {t}").collect()))))
    s.sql("set spark.sql.parquet.enableVectorizedReader=true")
    return "; ".join(r)
for tt in ("cow", "mor"):
    for null in ("not null", ""):
        for then in ("altered", "then_update_b", "then_insert_c"):
            t = f"{tt}_{'required' if null else 'nullable'}_{then}"
            r = go(lambda: s.sql(f"create table {t} (id string, d double {null}, v int) using hudi tblproperties (type='{tt}', primaryKey='id', preCombineField='v') location '{out}/{t}'") and "ok"); print("P22 create", t, r, flush=True)
            r = go(lambda: s.sql(f"insert into {t} select 'a', cast(9.995 as double), 1 union all select 'b', cast(2.5 as double), 1") and "ok"); print("P22 insert", t, r, flush=True)
            print("P22 before", t, "| d nullable", go(lambda: s.table(t).schema["d"].nullable), "|", read(t), flush=True)
            r = go(lambda: s.sql(f"alter table {t} alter column d type decimal(3,2)") and "ok"); print("P22 ALTER", t, r, flush=True)
            if then == "then_update_b": print("P22 spark update b", t, go(lambda: s.sql(f"update {t} set d = cast(3.00 as decimal(3,2)), v = 2 where id = 'b'") and "ok"), flush=True)
            if then == "then_insert_c": print("P22 spark insert c", t, go(lambda: s.sql(f"insert into {t} select 'c', cast(4.00 as decimal(3,2)), 1") and "ok"), flush=True)
            f = go(lambda: s.table(t).schema["d"]); print("P22 after", t, "| catalog d", f, "| by path", go(lambda: s.read.format("hudi").load(f"{out}/{t}").schema["d"]), "|", read(t), flush=True)
