# Spark 4.1.4 / Hudi 1.2.1, event-time ordering: a null-ordering delete next to a live row of the same key, and a later upsert over a stored null.
import itertools, os, sys
root, meta = sys.argv[1] + sys.argv[2], sys.argv[2]
from pyspark.sql import SparkSession
spark = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
         .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension").config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog").getOrCreate())
spark.sparkContext.setLogLevel("OFF")
def write(p, t, rows, op, mode, extra):
    o = {"hoodie.table.name": "t", "hoodie.datasource.write.recordkey.field": "id", "hoodie.datasource.write.partitionpath.field": "city", "hoodie.datasource.write.operation": op,
         "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.SimpleKeyGenerator", "hoodie.metadata.enable": "false",
         "hoodie.insert.shuffle.parallelism": "1", "hoodie.upsert.shuffle.parallelism": "1", **extra}
    c = (lambda v: None if v is None else str(v)) if t == "string" else (lambda v: v)
    spark.createDataFrame([(i, c(ts), v, "sf", v == "del") for i, ts, v in rows], f"id string, ts {t}, val string, city string, _hoodie_is_deleted boolean").coalesce(1).write.format("hudi").options(**o).mode(mode).save(p)
def show(p):
    try: return sorted("/".join(str(x) for x in r) for r in spark.read.format("hudi").load(p).select("id", "ts", "val").collect())
    except Exception as e: return "ERR " + str(e).splitlines()[0][:150]
def why(f):
    try: f(); return "OK"
    except Exception as e:
        l = [x.strip() for x in str(e).splitlines()]
        return "ERR " + (next((x for x in l if "rdering" in x), None) or next((x for x in reversed(l) if x.startswith("Caused by")), l[0]))[:200]
cases = [("live 6, then null delete", 5, [("a", 6, "a1"), ("a", None, "del")]), ("null delete, then live 6", 5, [("a", None, "del"), ("a", 6, "a1")]),
         ("null delete alone", 5, [("a", None, "del")]), ("control: live 6, then delete 7", 5, [("a", 6, "a1"), ("a", 7, "del")]), ("control: live 6, then delete 4", 5, [("a", 6, "a1"), ("a", 4, "del")]),
         ("stored null, incoming 5", None, [("a", 5, "a1")]), ("stored null, incoming -5", None, [("a", -5, "a1")])]
n = 0
for ver, t, op in itertools.product(["9", "8"], ["string", "long"], ["insert", "bulk_insert"]):
    for case, stored, rows in cases:
        if op == "bulk_insert" and stored is not None: continue
        n += 1; p = f"{root}/n{n}"
        cfg = {"hoodie.write.table.version": ver, "hoodie.populate.meta.fields": meta, "hoodie.datasource.write.precombine.field": "ts", "hoodie.write.auto.upgrade": "false", "hoodie.index.type": "GLOBAL_SIMPLE", "hoodie.record.merge.mode": "EVENT_TIME_ORDERING"}
        first = why(lambda: write(p, t, [("a", stored, "a0"), ("z", 1, "z0")], op, "overwrite", cfg))
        r = why(lambda: write(p, t, rows, "upsert", "append", cfg)) if first == "OK" else "-"
        print(f"P1698S v{ver} meta={meta} {t} | {case} | first {op} {first} | {r} | {show(p) if first == 'OK' else '-'}", flush=True)
