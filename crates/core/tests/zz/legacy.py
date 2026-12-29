# PR 1701: payload tables written by Spark (and Hudi Streamer), read by Spark and by hudi-rs.
import sys, os, glob
OUT, MODE = sys.argv[1], sys.argv[2]
M = "org.apache.hudi.common.model."
PAY = {"nondef": M + "OverwriteNonDefaultsWithLatestAvroPayload", "dms": M + "AWSDmsAvroPayload"}
BASE = "id string, ts bigint, n int, s string, Op string"
# each case: list of (rows, extra column)
CASES = {
  "older_value_then_null":   [([("a", 5, 1, "x", "I")], 0), ([("a", 6, 5, "y", "U")], 0), ([("a", 7, 6, None, "U")], 0)],
  "control_one_update":      [([("a", 1, 1, "x", "I")], 0), ([("a", 2, None, None, "U")], 0)],
  "value_then_null":         [([("a", 1, 1, "x", "I")], 0), ([("a", 2, 5, "y", "U")], 0), ([("a", 3, None, None, "U")], 0)],
  "null_then_value":         [([("a", 1, 1, "x", "I")], 0), ([("a", 2, None, None, "U")], 0), ([("a", 3, 5, "y", "U")], 0)],
  "null_then_new_column":    [([("a", 1, 1, "x", "I"), ("b", 1, 2, "x", "I")], 0), ([("a", 2, None, None, "U")], 0), ([("b", 3, 9, "z", "U", 7)], 1)],
  "value_null_new_column":   [([("a", 1, 1, "x", "I"), ("b", 1, 2, "x", "I")], 0), ([("a", 2, 5, "y", "U")], 0), ([("a", 3, None, None, "U")], 0), ([("b", 3, 9, "z", "U", 7)], 1)],
  "delete":                  [([("a", 1, 1, "x", "I"), ("b", 1, 2, "x", "I")], 0), ([("a", 2, 1, "x", "D")], 0)],
  "older_delete":            [([("a", 5, 1, "x", "I"), ("b", 1, 2, "x", "I")], 0), ([("a", 2, 1, "x", "D")], 0)],
  "delete_then_older_row":   [([("a", 1, 1, "x", "I"), ("b", 1, 2, "x", "I")], 0), ([("a", 5, 1, "x", "D")], 0), ([("a", 3, 7, "y", "I")], 0)],
  "older_update":            [([("a", 5, 1, "x", "I"), ("b", 1, 2, "x", "I")], 0), ([("a", 2, 7, "y", "U")], 0)],
  "lower_case_d":            [([("a", 1, 1, "x", "I"), ("b", 1, 2, "x", "I")], 0), ([("a", 2, 1, "x", "d")], 0)],
}
PROJ = [None, ["id", "ts", "n"], ["id", "n"], ["id", "n", "c"], ["id", "ts", "n", "s", "Op"]]
def tables():
    return sorted(os.path.dirname(p) for p in glob.glob(OUT + "/*/*/*/.hoodie"))
def name(p): return os.path.relpath(p, OUT)
def line(who, p, proj, rows): print(f"P3 {name(p)} | {'all' if proj is None else ','.join(proj)} | {who} | {rows}", flush=True)
if MODE in ("write", "read"):
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[2]").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
         .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog").config("spark.ui.enabled", "false").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
if MODE == "write":
    import json
    for f in sorted(glob.glob(OUT + "/v*/nondef/schema_default")):
        t = s.read.format("hudi").load(f); print("P3 schema", name(f), t.schema.simpleString()[:300], [l.strip()[:900] for x in glob.glob(f + "/.hoodie/**/hoodie.properties", recursive=True)[:1] for l in open(x) if "create.schema" in l], flush=True)
    for ver in ("6", "8", "9"):
        for pay, cls in PAY.items():
            for case, commits in CASES.items():
                p = f"{OUT}/v{ver}/{pay}/{case}"
                o = {"hoodie.table.name": "t", "hoodie.datasource.write.table.type": "MERGE_ON_READ", "hoodie.datasource.write.recordkey.field": "id",
                     "hoodie.datasource.write.precombine.field": "ts", "hoodie.datasource.write.payload.class": cls, "hoodie.write.table.version": ver,
                     "hoodie.write.auto.upgrade": "false", "hoodie.compact.inline": "false"}
                try:
                    for i, (rows, extra) in enumerate(commits):
                        df = s.createDataFrame(rows, BASE + (", c int" if extra else ""))
                        df.coalesce(1).write.format("hudi").options(**o).option("hoodie.datasource.write.operation", "insert" if i == 0 else "upsert").mode("overwrite" if i == 0 else "append").save(p)
                except Exception as e: print(f"P3 WRITE FAILED {name(p)}: {str(e)[:300]}", flush=True)
elif MODE == "read":
    for p in tables():
        for proj in PROJ:
            if proj and "c" in proj and "new_column" not in p: continue
            try:
                df = s.read.format("hudi").load(p)
                cols = [c for c in df.columns if not c.startswith("_hoodie")] if proj is None else proj
                line("spark", p, proj, sorted((tuple(r[c] for c in sorted(cols)) for r in df.select(*cols).collect()), key=repr))
            except Exception as e: line("spark", p, proj, "ERR " + str(e)[:200])
else:
    from hudi import HudiTable, HudiReadOptions
    for p in tables():
        for proj in PROJ:
            if proj and "c" in proj and "new_column" not in p: continue
            for how in ("read", "stream", "sql"):
                try:
                    if how == "sql":
                        if "/v9/" not in p: continue
                        from datafusion import SessionContext
                        from hudi import HudiDataFusionDataSource
                        ctx = SessionContext(); src = HudiDataFusionDataSource(p)
                        (ctx.register_table if hasattr(ctx, "register_table") and not hasattr(ctx, "register_table_provider") else ctx.register_table)("t", src)
                        names = [f.name for f in HudiTable(p).get_schema()] if proj is None else proj
                        rs = [r for b in ctx.sql("select " + ", ".join(f'"{c}"' for c in names) + " from t").collect() for r in b.to_pylist()]
                        line(f"{MODE} sql", p, proj, sorted((tuple(r[c] for c in sorted(r) if not c.startswith("_hoodie")) for r in rs), key=repr)); continue
                    t = HudiTable(p); o = HudiReadOptions(projection=proj)
                    bs = list(t.read(o) if how == "read" else t.read_stream(o))
                    rs = [r for b in bs for r in b.to_pylist()]
                    line(f"{MODE} {how}", p, proj, sorted((tuple(r[c] for c in sorted(r) if not c.startswith("_hoodie")) for r in rs), key=repr))
                except Exception as e: line(f"{MODE} {how}", p, proj, "ERR " + str(e)[:160].replace("\n", " "))
