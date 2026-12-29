"""steps.py <python with 0.7.0>: runs the steps of three bug reports exactly as written, in /tmp, then CREATE INDEX on two tables."""
import json, pathlib, shutil, subprocess, sys
from hudi import HudiTable
from pyspark.sql import SparkSession
S = json.loads((pathlib.Path(__file__).parent / "steps.json").read_text()); OLD, NEW = sys.argv[1], sys.executable
s = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
     .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension").config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
     .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar").config("spark.sql.catalogImplementation", "in-memory").getOrCreate())
s.sparkContext.setLogLevel("OFF")
def say(*a): print("STEP", *a, flush=True)
def causes(e):
    j, out = getattr(e, "java_exception", None) or getattr(e, "_origin", None), []
    while j is not None and len(out) < 8: out.append(" ".join(str(j).split())[:330]); j = j.getCause()
    return out or [" ".join(str(e).split())[:300]]
def py(python, code):
    r = subprocess.run([python, "-c", code], capture_output=True, text=True); return "ok | " + r.stdout.strip() if r.returncode == 0 else "failed | " + r.stdout.strip() + " | " + r.stderr.strip().splitlines()[-1][:400]
def sql(text):
    out = []
    for q in filter(None, (x.strip() for x in text.split(";"))):
        try: out.append([tuple(r) for r in s.sql(q).collect()])
        except Exception as e: out.append(["ERROR"] + causes(e))
    return out
IDS = "from hudi import HudiTable\nprint(sorted(r['id'] for b in HudiTable({!r}, {!r}).read() for r in b.to_pylist()))"
def clear():
    for t in ("hidden_rows", "flat"): s.sql(f"drop table if exists {t}")
    for d in ("hidden_rows", "stored_setting", "flat", "partitioned", "reader"): shutil.rmtree("/tmp/" + d, ignore_errors=True)
OFF = {"hoodie.metadata.enable": "false"}
for build, python in (("main", NEW), ("0.7.0", OLD)):
    clear(); say("== hidden rows, all hudi-rs steps with", build); say(py(python, S["hidden"])); say(sql(S["hidden_sql"])); say("step 3:", py(python, "\n".join(S["hidden"].splitlines()[:4]) + "\n" + S["hidden_read"])); say("spark", sql("select id from hidden_rows"))
    say("metadata off, hudi-rs", py(python, IDS.format("/tmp/hidden_rows", OFF)), "| spark", sorted(r.id for r in s.read.format("hudi").option("hoodie.metadata.enable", "false").load("/tmp/hidden_rows").select("id").collect()))
    say("repair", sql("call delete_metadata_table(table => 'hidden_rows')"), sql("insert into hidden_rows (id, v) values ('d', 40)")); say("after it, hudi-rs", py(python, IDS.format("/tmp/hidden_rows", {})), "| spark", sql("select id from hidden_rows"))
clear(); say("== stored setting"); say(py(OLD, S["settings_old"])); say(py(NEW, S["settings_new"])); say("read", py(NEW, IDS.format("/tmp/stored_setting", {})))
p = pathlib.Path("/tmp/stored_setting/.hoodie/hoodie.properties"); p.write_text("".join(l for l in p.read_text().splitlines(True) if not l.startswith("hoodie.write.concurrency.mode"))); say("after removing the line", py(NEW, S["settings_new"]))
READER = """import pyarrow as pa
from hudi import HudiTable
K = "hoodie.read.file.group.reader.version"
rows = lambda ids, v: pa.table({"id": ids, "v": pa.array([v] * len(ids), pa.int64())})
"""
say("== stored reader version 1", py(OLD, READER + "HudiTable.create('/tmp/reader', record_key='id', table_type='mor', hudi_options={K: '1'})\nHudiTable('/tmp/reader').append(rows(['a', 'b'], 1))\nHudiTable('/tmp/reader').upsert(rows(['a'], 2))"))
for o in ("{}", "{K: '2'}"):
    for call in ("compact()", "update(\"id = 'a'\", {'v': 5})", "update('v = 1', {'v': 6})", "delete('v = 77')", "delete(\"id = 'zz'\")"): say(o, call, py(NEW, READER + f"print(HudiTable('/tmp/reader', {o}).{call})"))
clear(); say("== number to text"); say(py(NEW, S["text"])); say(sql(S["text_sql"])); say("hudi-rs", py(NEW, IDS.format("/tmp/flat", {}))); sql("set hoodie.enable.data.skipping=false"); say("without data skipping", sql("select id from flat where v = '5'")); sql("reset hoodie.enable.data.skipping")
say("rollback", py(NEW, "from hudi import HudiTable\ntable = HudiTable('/tmp/partitioned')\nfor instant in table.pending_commits(): print(instant, table.rollback(instant))\nprint(table.pending_commits())"))
clear(); say("same without column stats", py(NEW, S["text"].replace("**options)\n    HudiTable(path).append", "column_stats_enabled=False, **options)\n    HudiTable(path).append"))); say(sql(S["text_sql"])); say("partitioned", py(NEW, IDS.format("/tmp/partitioned", {})))
for who in ("hudi-rs", "spark"):
    name = "idx_" + who.replace("-", "_"); path = "/tmp/" + name; shutil.rmtree(path, ignore_errors=True); say("== CREATE INDEX, table made by", who)
    if who == "spark": sql(f"create table {name} (id string, ts bigint, s string) using hudi tblproperties (primaryKey='id', 'hoodie.metadata.record.index.enable'='true') location '{path}'; insert into {name} values ('a', 1, 'x')")
    else: say(py(NEW, f"import pyarrow as pa\nfrom hudi import HudiTable\nHudiTable.create({path!r}, record_key='id', table_name={name!r}).append(pa.table({{'id': ['a'], 'ts': pa.array([1], pa.int64()), 's': ['x']}}))")); sql(f"create table {name} using hudi location '{path}'")
    for q in (f"create index s_idx on {name} (s)", f"show indexes from {name}", f"insert into {name} (id, ts, s) values ('b', 1, 'y')", f"select id from {name}", f"drop index s_idx on {name}", f"insert into {name} (id, ts, s) values ('c', 1, 'z')", f"select id from {name}"):
        say(q); [say("     ", x) for x in sql(q)[0]]
say("END")
