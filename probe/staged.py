"""Writes by hudi-rs after Spark changed a column's type, and filtered Spark reads after them."""
import json, os, subprocess, sys, traceback
from importlib.metadata import version
from pyspark.sql import SparkSession

OUT, OLD, MAIN = sys.argv[1], sys.argv[2], sys.argv[3]
s = (SparkSession.builder.master("local[4]").config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
     .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
     .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
     .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
     .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
     .config("spark.sql.warehouse.dir", OUT + "/warehouse").config("spark.sql.catalogImplementation", "in-memory").getOrCreate())
s.sparkContext.setLogLevel("ERROR")


def say(*a): print("ROOT", *a, flush=True)


WRITE = """
import json, os, sys
import pyarrow as pa
from hudi import HudiCreateHandle, HudiTable
path, name, kind, part = json.loads(sys.argv[1])
def rows(ids, values, typ, p="p0"): return pa.table({"id": ids, "ts": pa.array([1] * len(ids), pa.int64()), "v": pa.array(values, typ), "part": [p] * len(ids)})
HudiTable.create(path, record_key="id", ordering_fields="ts", table_name=name, table_type=kind, **({"partition_by": "part"} if part else {}))
HudiTable(path).append(rows(["a", "b"], [5, 100], pa.int64()))
HudiTable(path).append(rows(["d"], [7], pa.int64(), "p1"))
t = HudiTable(path)
where = next((d for d in os.listdir(path) if d.endswith("p0")), "") if part else ""
new = rows(["e"], ["zoo"], pa.string())
schema = pa.schema([pa.field("v", pa.string()) if f.name == "v" else f for f in t.get_schema()])
instant = t.start_commit("insert")
h = HudiCreateHandle(t.base_url, hudi_options=t.hudi_options(), storage_options=t.storage_options(), data_schema=schema, instant=instant, partition_path=where, file_id="group-text", write_token="0-1-0", task_partition_id=0)
h.create_marker(); h.write(new); s = h.close()
try: t.commit(instant, [s], schema); print("commit ok")
except Exception as e: print("commit failed:", str(e)[:200])
try: print("hudi-rs reads", sorted((r["id"], r["v"]) for b in HudiTable(path).read() for r in b.to_pylist()))
except Exception as e: print("hudi-rs read failed:", str(e)[:200])
try: print("hudi-rs v = '5':", sorted(r["id"] for b in HudiTable(path).read(__import__("hudi").HudiReadOptions(filters=[("v", "=", "5")])) for r in b.to_pylist()))
except Exception as e: print("hudi-rs filter failed:", str(e)[:200])
"""


def values(path, where, conf):
    df = s.read.format("hudi")
    for k, v in conf.items(): df = df.option(k, v)
    try: return sorted(r.id for r in df.load(path).where(where).select("id").collect())
    except Exception as e: return "ERROR " + str(e).splitlines()[0][:160]


def case(build, python, kind, part):
    name = f"{build}_{kind}_{'partitioned' if part else 'flat'}"; path = f"{OUT}/{name}"; say("=====", name)
    r = subprocess.run([python, "-c", WRITE, json.dumps([path, name, kind, part])], capture_output=True, text=True)
    for l in (r.stdout if r.returncode == 0 else r.stderr[-300:]).strip().splitlines(): say("  ", l)
    for where in ("1 = 1", "v = '5'", "v = '100'", "v = '7'", "v = 'zoo'", "v >= '5'"):
        full, default, no_skip = values(path, where, {"hoodie.metadata.enable": "false"}), values(path, where, {}), values(path, where, {"hoodie.enable.data.skipping": "false"})
        say(f"  Spark {where}: no metadata table {full}, defaults {default}, defaults without data skipping {no_skip} {'' if full == default else '  <-- DIFFERS'}")
    try:
        for t in (3, 6):
            for r in s.read.format("hudi").load(path + "/.hoodie/metadata").where(f"type = {t} and ColumnStatsMetadata.columnName = 'v'").select("ColumnStatsMetadata.*").collect():
                say("  ", "file stats" if t == 3 else "partition stats", r.fileName[:20], *[{k: v for k, v in b.asDict(True).items() if v} for b in (r.minValue, r.maxValue) if b])
    except Exception as e: say("  stats", str(e).splitlines()[0][:160])


say("Spark", s.version)
for part in (True, False):
    for kind in ("cow", "mor"):
        case("main", MAIN, kind, part)
        case("fix", sys.executable, kind, part)
say("END")
