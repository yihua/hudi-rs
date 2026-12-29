"""more.py <new folder> <label> <python with hudi 0.7.0>: the open table report as written, and files with another timestamp unit than the table."""
import contextlib, glob, io, json, os, pathlib, subprocess, sys
from datetime import datetime, timezone
import pyarrow as pa, pyarrow.parquet as pq
from hudi import HudiReadOptions, HudiTable
from pyspark.sql import SparkSession
OUT, LABEL, OLD = sys.argv[1:4]; os.makedirs(OUT)
spark = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2").config("spark.sql.session.timeZone", "UTC")
     .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer").config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
     .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog").config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
     .config("spark.sql.warehouse.dir", OUT + "/warehouse").config("spark.sql.catalogImplementation", "in-memory").getOrCreate())
spark.sparkContext.setLogLevel("OFF")
def say(*a): print("MORE", *a, flush=True)
def one(e): return "ERROR " + type(e).__name__ + ": " + " ".join(l for l in str(e).splitlines() if "Exception" in l or "rror" in l)[:420]
def attempt(f):
    try: return f()
    except BaseException as e: return one(e)
say("==", LABEL, "spark", spark.version)
if LABEL == "new":
    for name, blocks in json.loads((pathlib.Path(__file__).parent / "blocks.json").read_text()).items():
        say("== report:", name); scope = {"spark": spark}
        for kind, code in blocks:
            out = io.StringIO()
            try:
                if kind == "sql":
                    for q in filter(None, (x.strip() for x in code.split(";"))): spark.sql(q).collect()
                else:
                    with contextlib.redirect_stdout(out): exec(code, scope)
                say("  ", kind, "ok |", " / ".join(out.getvalue().split("\n")))
            except BaseException as e: say("  ", kind, " / ".join(out.getvalue().split("\n")), one(e))
        spark.sql("reset")
    for kind in ("cow", "mor"):  # boolean marker, hudi-rs only
        path = f"{OUT}/bool_{kind}"; rows = lambda gone: pa.table({"id": ["a"], "gone": [gone]})
        def f():
            HudiTable.create(path, record_key="id", table_type=kind, hudi_options={"hoodie.payload.delete.field": "gone", "hoodie.payload.delete.marker": "true"})
            HudiTable(path).append(rows(False)); HudiTable(path).upsert(rows(True))
            return "hudi-rs reads", [(r["id"], r["gone"]) for b in HudiTable(path).read() for r in b.to_pylist()], "spark reads", [(r.id, r.gone) for r in spark.read.format("hudi").load(path).select("id", "gone").collect()]
        say("== boolean marker, hudi-rs only,", kind, attempt(f))
READ = """
import json, sys
from hudi import HudiReadOptions, HudiTable
for o, v in json.loads(sys.argv[2]):
    try: print(o, v, sorted(r["id"] for b in HudiTable(sys.argv[1]).read(HudiReadOptions(filters=[("at", o, v)])) for r in b.to_pylist()))
    except BaseException as e: print(o, v, "ERROR", " ".join(str(e).split())[:200])
"""
F = [(">=", "2024-01-01T00:00:00Z", ["new", "old"]), ("<", "2025-01-01T00:00:00Z", ["old"]), (">", "2025-01-01T00:00:00Z", ["new"]), ("=", "2024-01-01T12:00:00Z", ["old"])]
for unit in ("ms", "us"):
    for stats, create in (("no metadata table", {"metadata_table_enabled": False}), ("no column stats", {"column_stats_enabled": False, "partition_stats_enabled": False}), ("default", {})):
        for override in ((False, True) if unit == "ms" and LABEL == "new" else (False,)):
            path = f"{OUT}/{unit}_{stats.replace(' ', '_')}_{override}"; say(f"== hudi-rs writes {unit}, Spark appends micros | {stats}", "| with override" if override else "")
            try:
                HudiTable.create(path, record_key="id", partition_by="p", table_name="t", **create)
                HudiTable(path).append(pa.table({"id": ["old"], "p": ["x"], "at": pa.array([datetime(2024, 1, 1, 12, tzinfo=timezone.utc)], pa.timestamp(unit, "UTC"))}))
                o = {"hoodie.table.name": "t", "hoodie.datasource.write.recordkey.field": "id", "hoodie.datasource.write.partitionpath.field": "p", "hoodie.datasource.write.operation": "insert", "hoodie.parquet.small.file.limit": "0",
                     "hoodie.metadata.enable": str(stats != "no metadata table").lower(), "hoodie.metadata.global.record.level.index.enable": str(stats != "no metadata table").lower(),
                     **({"hoodie.metadata.index.column.stats.enable": "false", "hoodie.metadata.index.partition.stats.enable": "false"} if stats != "default" else {}), **({"hoodie.write.timestamp.logical.type.overrides": "at:timestamp-micros"} if override else {})}
                spark.sql("select 'new' as id, 'x' as p, timestamp'2026-01-01 12:00:00' as at").write.format("hudi").options(**o).mode("append").save(path)
            except BaseException as e: say("   write", one(e)); continue
            say("   files", [str(pq.ParquetFile(f).schema.to_arrow_schema().field("at").type) for f in sorted(glob.glob(path + "/**/*.parquet", recursive=True), key=os.path.getmtime) if "/.hoodie/" not in f], "| table", attempt(lambda: str(HudiTable(path).get_schema().field("at").type)))
            say("   all rows: hudi-rs", attempt(lambda: sorted((r["id"], str(r["at"])) for b in HudiTable(path).read() for r in b.to_pylist())), "| spark", attempt(lambda: sorted((r.id, str(r["at"])) for r in spark.read.format("hudi").load(path).select("id", "at").collect())))
            old = subprocess.run([OLD, "-c", READ, path, json.dumps([x[:2] for x in F])], capture_output=True, text=True).stdout.splitlines()
            for i, (op, val, want) in enumerate(F):
                got = attempt(lambda: sorted(r["id"] for b in HudiTable(path).read(HudiReadOptions(filters=[("at", op, val)])) for r in b.to_pylist())); sp = attempt(lambda: sorted(r.id for r in spark.read.format("hudi").load(path).where(f"at {op} timestamp'{val}'").select("id").collect()))
                say(f"   at {op} {val}: spark {sp}, main {got}", "" if got == want else "<-- expected " + str(want), "| 0.7.0:", old[i] if i < len(old) else "none")
say("END", LABEL)
