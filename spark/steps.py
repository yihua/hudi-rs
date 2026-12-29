"""steps.py <python with 0.7.0>: runs the steps of three bug reports exactly as written, in /tmp."""
import json, os, pathlib, shutil, subprocess, sys
from hudi import HudiTable
from pyspark.sql import SparkSession
S = json.loads((pathlib.Path(__file__).parent / "steps.json").read_text()); OLD = sys.argv[1]
s = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
     .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension").config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
     .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar").config("spark.sql.catalogImplementation", "in-memory").getOrCreate())
s.sparkContext.setLogLevel("OFF")
def say(*a): print("STEP", *a, flush=True)
def py(python, code):
    r = subprocess.run([python, "-c", code], capture_output=True, text=True); return "ok " + r.stdout.strip() if r.returncode == 0 else "failed: " + r.stderr.strip().splitlines()[-1][:400]
def sql(text):
    out = []
    for q in filter(None, (x.strip() for x in text.split(";"))):
        try: out.append([tuple(r) for r in s.sql(q).collect()])
        except Exception as e: out.append("ERROR " + " ".join(str(e).split())[:300])
    return out
def ids(path, o=None): return sorted(r["id"] for b in HudiTable(path, o).read() for r in b.to_pylist())
def clear():
    for d in ("t", "flat", "partitioned"): shutil.rmtree("/tmp/" + d, ignore_errors=True)
    for t in ("t", "flat"): s.sql(f"drop table if exists {t}")
for build, python in (("main", sys.executable), ("0.7.0", OLD)):
    clear(); say("hidden rows,", build, py(python, S["hidden"])); say(sql(S["hidden_sql"])); say("  hudi-rs", ids("/tmp/t"), "spark", sorted(r.id for r in s.table("t").select("id").collect()))
    say("  without the metadata table: hudi-rs", ids("/tmp/t", {"hoodie.metadata.enable": "false"}), "spark", sorted(r.id for r in s.read.format("hudi").option("hoodie.metadata.enable", "false").load("/tmp/t").select("id").collect()))
    say("  repair:", sql("call delete_metadata_table(table => 't'); insert into t (id, v) values ('d', 40)")); say("  hudi-rs", ids("/tmp/t"), "spark", sorted(r.id for r in s.table("t").select("id").collect()))
clear(); say("stored setting, 0.7.0 part", py(OLD, S["settings_old"]))
first, second = S["settings_new"].strip().rsplit("\n", 1)
head = "\n".join(l for l in S["settings_old"].splitlines() if l.startswith(("import", "from", "path", "MODE"))) + "\n"; more = first.splitlines()[0] + "\n"
say("  first append", py(sys.executable, head + first)); say("  second append", py(sys.executable, head + more + second)); say("  read", ids("/tmp/t"))
p = pathlib.Path("/tmp/t/.hoodie/hoodie.properties"); p.write_text("".join(l for l in p.read_text().splitlines(True) if not l.startswith("hoodie.write.concurrency.mode"))); say("  append after removing the line", py(sys.executable, head + first), ids("/tmp/t"))
clear(); say("number to text", py(sys.executable, S["text"])); say(sql(S["text_sql"])); say("  hudi-rs", ids("/tmp/flat")); s.sql("set hoodie.enable.data.skipping=false"); say("  without data skipping", sql("select id from flat where v = '5'")); s.sql("reset hoodie.enable.data.skipping")
t = HudiTable("/tmp/partitioned"); pending = t.pending_commits(); say("  partitioned table", ids("/tmp/partitioned"), "pending", pending); say("  rollback", [t.rollback(getattr(i, "timestamp", i)) for i in pending], ids("/tmp/partitioned"))
say("END")
