# PR 1739: does the gap check take healthy tables for damaged ones? Tables written by Spark 3.5.5 / Hudi 1.2.1.
import sys, os, shutil, glob
OUT, MODE = sys.argv[1], sys.argv[2]
B = {"hoodie.table.name": "t", "hoodie.datasource.write.recordkey.field": "id", "hoodie.datasource.write.precombine.field": "ts", "hoodie.datasource.write.partitionpath.field": "p",
     "hoodie.compact.inline": "false", "hoodie.clean.automatic": "false", "hoodie.parquet.small.file.limit": "0", "hoodie.metadata.record.index.enable": "true"}
CLEAN = {"hoodie.clean.automatic": "true", "hoodie.clean.commits.retained": "1", "hoodie.clean.async": "false"}
OFF, ON = {"hoodie.metadata.enable": "false", "hoodie.metadata.record.index.enable": "false"}, {"hoodie.metadata.enable": "true"}
MOR = {"hoodie.datasource.write.table.type": "MERGE_ON_READ"}
CMP = {"hoodie.compact.inline": "true", "hoodie.compact.inline.max.delta.commits": "2"}
up = lambda n, o: [("upsert", [("a", i, "x"), ("b", i, "x")], o) for i in range(2, 2 + n)]
# each table: list of (operation, rows, options)
T = {
  "from_start":             [("insert", [("a", 1, "x"), ("b", 1, "x")], ON)] + up(3, ON),
  "from_start_clean":       [("insert", [("a", 1, "x"), ("b", 1, "x")], ON)] + up(5, {**ON, **CLEAN}),
  "late_no_clean":          [("insert", [("a", 1, "x"), ("b", 1, "x")], OFF)] + up(3, OFF) + [("upsert", [("a", 20, "x")], ON)],
  "late_after_clean":       [("insert", [("a", 1, "x"), ("b", 1, "x")], OFF)] + up(5, {**OFF, **CLEAN}) + [("upsert", [("a", 20, "x")], ON)],
  "late_after_clean_mor":   [("insert", [("a", 1, "x"), ("b", 1, "x")], {**OFF, **MOR})] + up(6, {**OFF, **MOR, **CLEAN, **CMP}) + [("upsert", [("a", 20, "x")], {**ON, **MOR})],
  "late_after_overwrite":   [("insert", [("a", 1, "x"), ("b", 1, "x")], OFF), ("insert_overwrite", [("c", 2, "x")], OFF), ("upsert", [("c", 20, "x")], ON)],
  "late_overwrite_clean":   [("insert", [("a", 1, "x"), ("b", 1, "x")], OFF), ("insert_overwrite", [("c", 2, "x")], OFF), ("upsert", [("c", 3, "x")], {**OFF, **CLEAN}), ("upsert", [("c", 4, "x")], {**OFF, **CLEAN}), ("upsert", [("c", 20, "x")], ON)],
  "from_start_archived":    [("insert", [("a", 1, "x"), ("b", 1, "x")], ON)] + up(14, {**ON, **CLEAN, "hoodie.keep.min.commits": "3", "hoodie.keep.max.commits": "4", "hoodie.metadata.compact.max.delta.commits": "3"}),
}
def out(c, w, what, fn):
    try: r = fn()
    except Exception as e: r = f"ERR {type(e).__name__} {str(e)[:330]}".replace("\n", " ")
    print(f"P9 {c} | {w} | {what} | {r}", flush=True); return r
if MODE.startswith("spark"):
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[2]").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
         .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog").config("spark.ui.enabled", "false").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    def q(p, m): return " ".join(sorted("/".join(str(x) for x in r) for r in s.read.format("hudi").option("hoodie.metadata.enable", m).load(p).select("id", "ts").collect()))
if MODE == "spark-write":
    for c, steps in T.items():
        p = f"{OUT}/spark/{c}"
        def go():
            for i, (op, rows, o) in enumerate(steps):
                s.createDataFrame(rows, "id string, ts bigint, p string").coalesce(1).write.format("hudi").options(**{**B, **o}).option("hoodie.datasource.write.operation", op).mode("overwrite" if i == 0 else "append").save(p)
            tl = lambda d: sorted(os.path.basename(f) for f in glob.glob(f"{p}/.hoodie/{d}timeline/*") if not f.endswith(("requested", "inflight")) and os.path.isfile(f))
            return f"with MDT {q(p, 'true')} | without {q(p, 'false')} | files {len(glob.glob(p + '/x/*.parquet'))} | data timeline {[x.split('.')[-1] for x in tl('')]} | mdt first {tl('metadata/.hoodie/')[:3]} of {len(tl('metadata/.hoodie/'))}"
        out(c, "Spark", "reads", go)
        for w in ("main", "pr"): shutil.copytree(p, f"{OUT}/{w}/{c}")
elif MODE == "spark-read":
    for c in T:
        for w in ("main", "pr"): out(c, w, "Spark reads after the upsert", lambda: f"with MDT {q(f'{OUT}/{w}/{c}', 'true')} | without {q(f'{OUT}/{w}/{c}', 'false')}")
else:
    import pyarrow as pa, logging
    from hudi import HudiTable
    for c in T:
        p = f"{OUT}/{MODE}/{c}"
        rd = lambda: " ".join(sorted(f"{r['id']}/{r['ts']}" for b in HudiTable(p).read() for r in b.to_pylist()))
        out(c, MODE, "reads", rd)
        k = "c" if "overwrite" in c else "a"
        def up1():
            sc = pa.schema([("id", pa.string()), ("ts", pa.int64()), ("p", pa.string())])
            HudiTable(p).upsert(pa.table({"id": [k], "ts": [99], "p": ["x"]}, schema=sc)); return "ok, then reads " + rd()
        out(c, MODE, "upsert", up1)
