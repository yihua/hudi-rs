# PR 1745: the custom delete marker on upsert and update. Spark against hudi-rs (main and the PR) on copies of one Spark table.
import itertools, json, os, shutil, subprocess, sys
root = sys.argv[1]
COLS = ["id", "ts", "val", "op", "city"]
if len(sys.argv) > 2:  # hudi-rs step: <path> <json steps> <int marker?>
    import pyarrow as pa
    from hudi import HudiTable
    p, steps, isint = sys.argv[2], json.loads(sys.argv[3]), sys.argv[4] == "1"
    s = pa.schema([("id", pa.string()), ("ts", pa.int64()), ("val", pa.string()), ("op", pa.int32() if isint else pa.string()), ("city", pa.string())])
    try:
        for kind, arg in steps:
            t = HudiTable(p)
            if kind == "upsert": t.upsert(pa.table({c: [r[i] for r in arg] for i, c in enumerate(COLS)}, schema=s))
            else: t.update(f"id = '{arg}'", {"val": "upd"})
        said = "OK"
    except BaseException as e: said = "ERR " + str(e).replace("\n", " ")[:160]
    try: got = sorted("/".join(str(r[c]) for c in COLS) for b in HudiTable(p).read() for r in b.to_pylist())
    except BaseException as e: got = "ERR " + str(e)[:100]
    print(said, got); sys.exit()
from pyspark.sql import SparkSession
spark = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
         .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension").config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog").getOrCreate())
spark.sparkContext.setLogLevel("OFF")
def write(p, rows, op, mode, extra, isint):
    o = {"hoodie.table.name": "t", "hoodie.datasource.write.recordkey.field": "id", "hoodie.datasource.write.partitionpath.field": "city", "hoodie.datasource.write.operation": op,
         "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.SimpleKeyGenerator", "hoodie.metadata.enable": "false", "hoodie.parquet.small.file.limit": "0" if op == "insert" else "104857600",
         "hoodie.insert.shuffle.parallelism": "1", "hoodie.upsert.shuffle.parallelism": "1", **extra}
    spark.createDataFrame(rows, f"id string, ts long, val string, op {'int' if isint else 'string'}, city string").coalesce(1).write.format("hudi").options(**o).mode(mode).save(p)
def show(p):
    try: return str(sorted("/".join(str(x) for x in r) for r in spark.read.format("hudi").load(p).select(*COLS).collect()))
    except Exception as e: return "ERR " + str(e).splitlines()[0][:150]
def spark_steps(p, steps, cfg, isint):
    try:
        for kind, arg in steps:
            if kind == "upsert": write(p, [tuple(r) for r in arg], "upsert", "append", cfg, isint)
            else: spark.sql(f"update hudi.`{p}` set val = 'upd' where id = '{arg}'")
        return "OK"
    except Exception as e: return "ERR " + " ".join(l for l in str(e).splitlines() if "Exception" in l)[:200]
I, X = "I", "D"
base = [["a", 10, "a0", I, "sf"], ["b", 10, "b0", I, "sf"]]
def cases(I, X):
    b = [["a", 10, "a0", I, "sf"], ["b", 10, "b0", I, "sf"]]
    marked = [["a", 10, "a0", X, "sf"], ["b", 10, "b0", I, "sf"]]
    return {
        "newer marked row": (b, [["upsert", [["a", 20, "a1", X, "sf"]]]]),
        "older marked row": (b, [["upsert", [["a", 5, "a1", X, "sf"]]]]),
        "same-time marked row": (b, [["upsert", [["a", 10, "a1", X, "sf"]]]]),
        "marked row, key not stored": (b, [["upsert", [["n", 20, "n1", X, "sf"]]]]),
        "marked row in another partition, global index": (b, [["upsert", [["a", 20, "a1", X, "ny"]]]]),
        "one batch: live then newer marked": (b, [["upsert", [["a", 20, "a1", I, "sf"], ["a", 30, "a2", X, "sf"]]]]),
        "one batch: marked then newer live": (b, [["upsert", [["a", 20, "a1", X, "sf"], ["a", 30, "a2", I, "sf"]]]]),
        "one batch: newer marked then older live": (b, [["upsert", [["a", 30, "a1", X, "sf"], ["a", 20, "a2", I, "sf"]]]]),
        "delete, then a newer live row": (b, [["upsert", [["a", 20, "a1", X, "sf"]]], ["upsert", [["a", 30, "a2", I, "sf"]]]]),
        "stored row has the marker, another key upserted": (marked, [["upsert", [["b", 20, "b1", I, "sf"]]]]),
        "stored row has the marker, older live row upserted": (marked, [["upsert", [["a", 5, "a1", I, "sf"]]]]),
        "stored row has the marker, UPDATE of another column": (marked, [["update", "a"]]),
        "null marker value": (b, [["upsert", [["a", 20, "a1", None, "sf"]]]]),
    }
n = 0
for tt, mode, isint in itertools.product(["COPY_ON_WRITE", "MERGE_ON_READ"], ["COMMIT_TIME_ORDERING", "EVENT_TIME_ORDERING"], [False, True]):
    for name, (first, steps) in (cases(0, 1) if isint else cases("I", "D")).items():
        if isint and not name.startswith(("newer marked", "one batch: live", "stored row has the marker, UPDATE", "null")): continue
        n += 1; p = f"{root}/t{n}"
        cfg = {"hoodie.record.merge.mode": mode, "hoodie.payload.delete.field": "op", "hoodie.payload.delete.marker": "1" if isint else "D", "hoodie.write.table.version": "9", "hoodie.write.auto.upgrade": "false",
               "hoodie.datasource.write.table.type": tt, "hoodie.index.type": "GLOBAL_SIMPLE" if "global" in name else "SIMPLE"}
        if mode.startswith("EVENT"): cfg["hoodie.datasource.write.precombine.field"] = "ts"
        head = f"P45 {tt} {mode[:6]} {'int' if isint else 'text'} | {name}"
        try: write(p, [tuple(r) for r in first], "bulk_insert", "overwrite", cfg, isint)
        except Exception as e: print(head, "| FIRST WRITE", str(e).splitlines()[0][:150], flush=True); continue
        out = []
        for env in ("main", "pr"):
            c = f"{p}_{env}"; shutil.copytree(p, c)
            e = {k: v for k, v in os.environ.items() if not k.startswith("PY")}
            r = subprocess.run([f"{os.environ['RUNNER_TEMP']}/{env}/bin/python", "-I", os.path.abspath(__file__), root, c, json.dumps(steps), str(int(isint))], capture_output=True, text=True, env=e)
            out.append(f"{env}: {(r.stdout.strip() or r.stderr.strip()[-200:])}".replace("\n", " "))
        print(head, "| stored", show(p), "| spark:", spark_steps(p, steps, cfg, isint), show(p), "|", " | ".join(out), flush=True)
