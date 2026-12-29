# #1577: does compact() store the null for good? Tables written by Spark, compacted by hudi-rs or by Spark.
import sys, os, glob, shutil
OUT, MODE = sys.argv[1], sys.argv[2]
CLS = "org.apache.hudi.common.model.OverwriteNonDefaultsWithLatestAvroPayload"
WHO = ["main", "v070", "rc1"]
B = "id string, b bigint, ts bigint"
CASES = {
  "no_added_column": [([("a", 1, 1)], B), ([("a", 5, 2)], B), ([("a", None, 3)], B)],
  "added_column":    [([("a", 1, 1)], B), ([("a", 5, 2)], B), ([("a", None, 3)], B), ([("k", 8, 4, "new")], B + ", d string")],
}
def opts(case):
    return {"hoodie.table.name": "t", "hoodie.datasource.write.table.type": "MERGE_ON_READ", "hoodie.datasource.write.recordkey.field": "id",
            "hoodie.datasource.write.precombine.field": "ts", "hoodie.datasource.write.payload.class": CLS, "hoodie.compact.inline": "false"}
if MODE.startswith("spark"):
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[2]").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
         .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog").config("spark.ui.enabled", "false").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    def q(p, **o): return sorted((tuple(r) for r in s.read.format("hudi").options(**o).load(p).select("id", "b").collect()), key=repr)
if MODE == "spark-write":
    for c, commits in CASES.items():
        p = f"{OUT}/spark/{c}"
        for i, (rows, sch) in enumerate(commits):
            s.createDataFrame(rows, sch).coalesce(1).write.format("hudi").options(**opts(c)).option("hoodie.datasource.write.operation", "insert" if i == 0 else "upsert").mode("overwrite" if i == 0 else "append").save(p)
        print(f"P4 {c} | before compaction | Spark reads | {q(p)}", flush=True)
        for w in WHO: shutil.copytree(p, f"{OUT}/{w}/{c}")
    print("P4 props", [l.strip() for l in open(f"{OUT}/spark/added_column/.hoodie/hoodie.properties") if any(k in l for k in ("table.version", "partial.update", "merge.mode"))], flush=True)
    for c in CASES:
        p = f"{OUT}/spark/{c}"
        r = s.sql(f"call run_compaction(op => 'scheduleAndExecute', path => '{p}', options => 'hoodie.compact.inline.max.delta.commits=1')").collect()
        print(f"P4 {c} | Spark compacted | result | {[tuple(x) for x in r]}", flush=True)
elif MODE == "spark-read":
    for c in CASES:
        for w in ["spark"] + WHO:
            p = f"{OUT}/{w}/{c}"
            print(f"P4 {c} | compacted by {w} | Spark reads | {q(p)} | read optimized {q(p, **{'hoodie.datasource.query.type': 'read_optimized'})}", flush=True)
else:
    import pyarrow.parquet as pq
    from hudi import HudiTable
    import importlib.metadata as im
    print(f"P4 version {MODE} hudi {im.version('hudi')}", flush=True)
    def rd(p): return sorted(((r["id"], r["b"]) for b in HudiTable(p).read() for r in b.to_pylist()), key=repr)
    for c in CASES:
        p = f"{OUT}/{MODE}/{c}"
        try:
            print(f"P4 {c} | before compaction | {MODE} reads all columns | {rd(p)}", flush=True)
            old = set(glob.glob(p + "/**/*.parquet", recursive=True))
            r = HudiTable(p).compact(); print(f"P4 {c} | {MODE} compact() | {str(r)[:220]}", flush=True)
            new = [f for f in set(glob.glob(p + "/**/*.parquet", recursive=True)) - old if "/.hoodie/" not in f]
            print(f"P4 {c} | after {MODE} compact() | {MODE} reads | {rd(p)} | new base files {[sorted(((x['id'], x['b']) for x in pq.ParquetFile(f).read().to_pylist()), key=repr) for f in new]}", flush=True)
        except Exception as e: print(f"P4 {c} | {MODE} | ERR {type(e).__name__} {str(e)[:300]}", flush=True)
