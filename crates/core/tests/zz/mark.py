# PR 1738: custom delete marker on a boolean column, tables written by hudi-rs, checked with Spark.
import sys, os
OUT, MODE = sys.argv[1], sys.argv[2]
WHO = ["main", "pr"]
T, F = True, False
# name: (column type, marker, table type, ordering, table version, base rows, upsert rows)
B = [("a", 1, F), ("b", 1, F), ("c", 1, None), ("d", 1, T)]; U = [("a", 2, T), ("b", 2, F), ("c", 2, None)]
N = lambda rows, y, n: [(i, t, None if v is None else (y if v else n)) for i, t, v in rows]
CASES = {
  "bool_true":        ("bool", "true", "mor", None, 9, B, U),
  "bool_true_event":  ("bool", "true", "mor", "ts", 9, B, U),
  "bool_true_older":  ("bool", "true", "mor", "ts", 9, B, [("a", 0, T), ("b", 2, F)]),
  "bool_true_v8":     ("bool", "true", "mor", "ts", 8, B, U),
  "bool_false":       ("bool", "false", "mor", None, 9, B, U),
  "bool_True":        ("bool", "True", "mor", None, 9, B, U),
  "bool_1":           ("bool", "1", "mor", None, 9, B, U),
  "string_true":      ("str", "true", "mor", None, 9, N(B, "true", "false"), N(U, "true", "false")),
  "string_true_event":("str", "true", "mor", "ts", 9, N(B, "true", "false"), N(U, "true", "false")),
  "int_1":            ("int", "1", "mor", None, 9, N(B, 1, 0), N(U, 1, 0)),
  "bool_true_cow":    ("bool", "true", "cow", None, 9, B, U),
  "string_true_cow":  ("str", "true", "cow", None, 9, N(B, "true", "false"), N(U, "true", "false")),
}
def out(c, w, what, fn):
    try: r = fn()
    except Exception as e: r = f"ERR {type(e).__name__} {str(e)[:200]}".replace("\n", " ")
    print(f"P9 {c} | {w} | {what} | {r}", flush=True)
if MODE == "spark":
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[2]").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
         .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog").config("spark.ui.enabled", "false").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    def q(p, *cols, **o): return " ".join(sorted("/".join(str(x) for x in r) for r in s.read.format("hudi").options(**o).load(p).select(*cols).collect())) or "NO ROWS"
    for c in CASES:
        for w in WHO:
            for step in ("upserted", "compacted", "back"):
                p = f"{OUT}/{w}/{step}/{c}"
                if os.path.isdir(p):
                    out(c, w, f"Spark reads {step}", lambda: q(p, "id", "ts", "mark"))
                    if step == "upserted": out(c, w, "Spark reads ids only", lambda: q(p, "id"))
else:
    import shutil, pyarrow as pa, importlib.metadata as im
    from hudi import HudiTable, HudiReadOptions, HudiQueryType
    print(f"P9 {MODE} hudi {im.version('hudi')}", flush=True)
    TY = {"bool": pa.bool_(), "str": pa.string(), "int": pa.int32()}
    def tab(ty, rows): return pa.table({"id": pa.array([r[0] for r in rows], pa.string()), "ts": pa.array([r[1] for r in rows], pa.int64()), "mark": pa.array([r[2] for r in rows], TY[ty])})
    def rd(p, o=None, cols=("id", "ts", "mark"), inc=False):
        t = HudiTable(p); o = o or HudiReadOptions()
        return " ".join(sorted("/".join(str(r[k]) for k in cols) for b in t.read(o) for r in b.to_pylist())) or "NO ROWS"
    for c, (ty, marker, typ, order, ver, base, ups) in CASES.items():
        p = f"{OUT}/{MODE}/upserted/{c}"
        try:
            HudiTable.create(p, record_key="id", table_type=typ, ordering_fields=order, table_version=ver, table_name="t",
                             hudi_options={"hoodie.payload.delete.field": "mark", "hoodie.payload.delete.marker": marker})
            HudiTable(p).append(tab(ty, base)); out(c, MODE, "reads after append", lambda: rd(p))
            HudiTable(p).upsert(tab(ty, ups))
        except Exception as e: print(f"P9 {c} | {MODE} | WRITE ERR {type(e).__name__} {str(e)[:250]}".replace("\n", " "), flush=True); continue
        out(c, MODE, "reads upserted", lambda: rd(p))
        out(c, MODE, "reads ids only", lambda: rd(p, HudiReadOptions(projection=["id"]), ("id",)))
        out(c, MODE, "reads ts > 1", lambda: rd(p, HudiReadOptions(filters=[("ts", ">", "1")])))
        def inc():
            o = HudiReadOptions().with_query_type(HudiQueryType.Incremental).with_start_timestamp("0")
            return rd(p, o)
        out(c, MODE, "reads incremental", inc)
        if typ == "mor":
            p2 = f"{OUT}/{MODE}/compacted/{c}"; shutil.copytree(p, p2)
            out(c, MODE, "compact()", lambda: str(HudiTable(p2).compact())[:160]); out(c, MODE, "reads compacted", lambda: rd(p2))
        p3 = f"{OUT}/{MODE}/back/{c}"; shutil.copytree(p if typ == "cow" else p2, p3)
        live = {"bool": (marker != "true"), "str": "x", "int": 7}[ty]
        out(c, MODE, "upsert a again, unmarked", lambda: str(HudiTable(p3).upsert(tab(ty, [("a", 9, live)])))[:160]); out(c, MODE, "reads back", lambda: rd(p3))
