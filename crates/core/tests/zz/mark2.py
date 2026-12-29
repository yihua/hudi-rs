# PR 1738, second run: an update of a visible row whose marker is set, and a late row after a delete.
import sys, os, shutil
OUT, MODE = sys.argv[1], sys.argv[2]
WHO = ["main", "pr"]; CASES = [(k, ty) for k in ("update", "late_rli_off", "late_rli_on") for ty in ("bool", "str")]
def val(ty, v): return v if ty == "bool" else ("true" if v else "false")
def out(c, w, what, fn):
    try: r = fn()
    except Exception as e: r = f"ERR {type(e).__name__} {str(e)[:220]}".replace("\n", " ")
    print(f"P9 {c} | {w} | {what} | {r}", flush=True)
if MODE == "spark":
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[2]").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
         .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog").config("spark.ui.enabled", "false").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    def q(p): return " ".join(sorted("/".join(str(x) for x in r) for r in s.read.format("hudi").load(p).select("id", "ts", "mark").collect())) or "NO ROWS"
    for k, ty in CASES:
        c = f"{k}_{ty}"
        for w in WHO:
            if os.path.isdir(f"{OUT}/{w}/{c}"): out(c, w, "Spark reads what hudi-rs wrote", lambda: q(f"{OUT}/{w}/{c}"))
        b = f"{OUT}/main/base_{c}"
        if not os.path.isdir(b): continue
        def own():
            p = f"{OUT}/spark_{c}"; shutil.copytree(b, p)
            o = {"hoodie.table.name": "t", "hoodie.datasource.write.operation": "upsert", "hoodie.datasource.write.recordkey.field": "id", "hoodie.payload.delete.field": "mark", "hoodie.payload.delete.marker": "true", "hoodie.compact.inline": "false"}
            if k != "update": o["hoodie.datasource.write.precombine.field"] = "ts"
            ups = [("a", 5, val(ty, True))] if k == "update" else [("a", 5, val(ty, False))]
            t = "boolean" if ty == "bool" else "string"
            first = q(p)
            if k != "update": s.createDataFrame([("a", 10, val(ty, True))], f"id string, ts bigint, mark {t}").write.format("hudi").options(**o).mode("append").save(p); first += " -> after delete " + q(p)
            s.createDataFrame(ups, f"id string, ts bigint, mark {t}").write.format("hudi").options(**o).mode("append").save(p)
            return first + " -> end " + q(p)
        out(c, "Spark", "Spark does the same writes on the base table", own)
else:
    import pyarrow as pa
    from hudi import HudiTable
    TY = {"bool": pa.bool_(), "str": pa.string()}
    def tab(ty, rows): return pa.table({"id": pa.array([r[0] for r in rows], pa.string()), "ts": pa.array([r[1] for r in rows], pa.int64()), "mark": pa.array([val(ty, r[2]) for r in rows], TY[ty])})
    def rd(p): return " ".join(sorted(f"{r['id']}/{r['ts']}/{r['mark']}" for b in HudiTable(p).read() for r in b.to_pylist())) or "NO ROWS"
    for k, ty in CASES:
        c = f"{k}_{ty}"; p = f"{OUT}/{MODE}/{c}"
        def go():
            HudiTable.create(p, record_key="id", table_type="mor", table_name="t", ordering_fields=None if k == "update" else "ts",
                             record_index_enabled=(k != "late_rli_off"), hudi_options={"hoodie.payload.delete.field": "mark", "hoodie.payload.delete.marker": "true"})
            HudiTable(p).append(tab(ty, [("a", 1, k == "update"), ("b", 1, False)])); r = rd(p)
            shutil.copytree(p, f"{OUT}/{MODE}/base_{c}")
            if k == "update": HudiTable(p).update("id = 'a'", {"ts": 5}); return r + " -> end " + rd(p)
            HudiTable(p).upsert(tab(ty, [("a", 10, True)])); r += " -> after delete " + rd(p)
            HudiTable(p).upsert(tab(ty, [("a", 5, False)])); return r + " -> end " + rd(p)
        out(c, MODE, "hudi-rs writes and reads", go)
