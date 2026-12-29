"""Which tables an ordinary Spark insert exposes on main, how Java reads our root file, and the partition guard."""
import json, os, shutil, subprocess, sys, traceback
from importlib.metadata import version
import pyarrow as pa
from hudi import HudiReadOptions, HudiTable
from pyspark.sql import SparkSession

OUT, OLD, MAIN = sys.argv[1], sys.argv[2], sys.argv[3]  # folder for tables, python with hudi 0.7.0, python with main
s = (SparkSession.builder.master("local[4]").config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
     .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
     .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
     .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
     .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
     .config("spark.sql.warehouse.dir", OUT + "/warehouse").config("spark.sql.catalogImplementation", "in-memory").getOrCreate())
s.sparkContext.setLogLevel("ERROR")
INDEXES = {"hoodie.metadata.enable": "true", "hoodie.metadata.record.index.enable": "true", "hoodie.metadata.index.column.stats.enable": "true", "hoodie.metadata.index.partition.stats.enable": "true"}
FILE = ".hoodie_partition_metadata"
results = []


def say(*a): print("ROOT", *a, flush=True)


OLD_CODE = """
import json, sys
import pyarrow as pa
from hudi import HudiTable
a = json.loads(sys.argv[1])
def t(rows): return pa.table({"id": [r[0] for r in rows], "ts": pa.array([r[1] for r in rows], pa.int64()), "city": [r[2] for r in rows], "part": [r[3] for r in rows]})
HudiTable.create(a["path"], record_key="id", ordering_fields="ts", table_name=a["name"], table_type=a["type"], metadata_table_enabled=a["mdt"], **({"partition_by": "part"} if a["part"] else {}))
HudiTable(a["path"]).append(t(a["first"]))
HudiTable(a["path"]).upsert(t(a["second"]))
"""
FIRST = [(f"k{i:03}", 1, f"c{i % 5}", f"p{i % 4}") for i in range(40)]
SECOND = [("k001", 2, "up", "p1"), ("k002", 2, "up", "p2")]


def table(rows): return pa.table({"id": [r[0] for r in rows], "ts": pa.array([r[1] for r in rows], pa.int64()), "city": [r[2] for r in rows], "part": [r[3] for r in rows]})


def create(python, path, name, kind, mdt, part=False):
    r = subprocess.run([python, "-c", OLD_CODE, json.dumps(dict(path=path, name=name, type=kind, mdt=mdt, part=part, first=FIRST, second=SECOND))], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr[-800:]


def root(path):
    f = f"{path}/{FILE}"
    return open(f).read() if os.path.exists(f) else None


def spark_rows(path, mdt): return sorted((r.id, r.ts, r.city) for r in s.read.format("hudi").option("hoodie.metadata.enable", mdt).load(path).select("id", "ts", "city").collect())


def rust_rows(path, options=None): return sorted((r["id"], r["ts"], r["city"]) for b in HudiTable(path, options).read() for r in b.to_pylist())


def check(path, want):
    """The list of what is wrong; empty when all reads and key lookups agree with `want`."""
    want, bad = sorted(want), []
    for label, got in (("Spark without metadata table", spark_rows(path, "false")), ("Spark with it", spark_rows(path, "true")),
                       ("hudi-rs", rust_rows(path)), ("hudi-rs without metadata table", rust_rows(path, {"hoodie.metadata.enable": "false"}))):
        if got != want: bad.append(f"{label}: {len(got)} of {len(want)} rows")
    keys = [r[0] for r in want]
    lost = [k for k in keys if sum(b.num_rows for b in HudiTable(path).read(HudiReadOptions(filters=[("id", "=", k)]))) != 1]
    if lost: bad.append(f"hudi-rs key lookups: {len(lost)} of {len(keys)} wrong")
    df = s.read.format("hudi").option("hoodie.metadata.enable", "true").option("hoodie.metadata.record.index.enable", "true").option("hoodie.enable.data.skipping", "true").load(path)
    lost = [k for k in keys if df.where(f"id = '{k}'").count() != 1]
    if lost: bad.append(f"Spark key lookups: {len(lost)} of {len(keys)} wrong")
    return bad


def check_index(path, want):
    m = s.read.format("hudi").load(path + "/.hoodie/metadata").where("type = 5")
    indexed, keys = {r.key for r in m.select("key").collect()}, {r[0] for r in want}
    return [] if indexed == keys else [f"record index: {len(keys - indexed)} keys missing, {len(indexed - keys)} extra"]


def write(path, verb, rows):
    t, rows = HudiTable(path), dict((r[0], r) for r in rows)
    if verb == "append": new = [("new", 1, "rs", "p0")]; t.append(table(new))
    elif verb == "upsert": new = [("k000", 9, "rs", "p0"), ("new", 1, "rs", "p0")]; t.upsert(table(new))
    elif verb == "delete": new = []; assert t.delete_keys(["k003"]).num_deletes == 1; del rows["k003"]
    elif verb == "compact": new = []; assert t.compact().requested_time
    rows.update((r[0], r) for r in new)
    return list(rows.values())


def rebuild(name, path, rows, mdt):
    """Spark deletes the metadata table if there is one, then builds it in one insert."""
    s.sql(f"create table {name} using hudi location '{path}'")
    if mdt:
        s.sql(f"call delete_metadata_table(table => '{name}')").collect()
        assert not os.path.exists(path + "/.hoodie/metadata")
    for k, v in INDEXES.items(): s.sql(f"set {k}={v}")
    try: s.sql(f"insert into {name} (id, ts, city, part) values ('spark', 1, 'sp', 'p0')")
    finally:
        for k in INDEXES: s.conf.unset(k)
    assert os.path.exists(path + "/.hoodie/metadata")
    return rows + [("spark", 1, "sp", "p0")]


def run(name, source, kind, mdt, verb, expect_ok, part=False):
    """One case. `verb` is the write by the new code between the older table and the rebuild, or None."""
    path = f"{OUT}/{name}"
    try:
        if os.path.isdir(source): shutil.copytree(source, path)
        else: create(source, path, name, kind, mdt, part)
        rows = [r for r in FIRST if r[0] not in ("k001", "k002")] + SECOND
        before = root(path)
        if verb: rows = write(path, verb, rows)
        after = root(path)
        flat = lambda rs: [r[:3] for r in rs]
        bad = [f"before the rebuild: {b}" for b in check(path, flat(rows))]
        rows = rebuild(name, path, rows, mdt)
        rebuilt = check(path, flat(rows)) + check_index(path, flat(rows))
        bad += [f"after the rebuild: {b}" for b in rebuilt]
        if not rebuilt:
            HudiTable(path).upsert(table([("k004", 7, "rs", "p0"), ("last", 1, "rs", "p0")]))
            rows = [r for r in rows if r[0] != "k004"] + [("k004", 7, "rs", "p0"), ("last", 1, "rs", "p0")]
            bad += [f"after one more hudi-rs upsert: {b}" for b in check(path, flat(rows)) + check_index(path, flat(rows))]
        ok = not bad
        say(f"{name}: root file before {before is not None}, after the new write {after is not None}; {'ALL PASS' if ok else 'ROWS HIDDEN OR WRONG'}")
        for b in bad: say("    ", b)
        if part and (before or after): bad.append("root file on a partitioned table"); ok = False
        results.append((name, "AS EXPECTED" if ok == expect_ok else "UNEXPECTED"))
    except Exception as e:
        say(f"{name}: ERROR {type(e).__name__}: {str(e)[:600]}"); traceback.print_exc(); results.append((name, "UNEXPECTED (error)"))
    return path



CREATE = """
import json, sys
import pyarrow as pa
from hudi import HudiTable
a = json.loads(sys.argv[1])
HudiTable.create(a["path"], record_key="id", ordering_fields="ts", table_name=a["name"], table_type=a["type"], **a["options"])
rows = a["rows"]
HudiTable(a["path"], a["open"]).append(pa.table({"id": [r[0] for r in rows], "ts": pa.array([r[1] for r in rows], pa.int64()), "city": [r[2] for r in rows], "part": [r[3] for r in rows]}))
"""
FLAT = [r[:3] for r in FIRST]


def insert(name, id, conf={}):
    for k, v in conf.items(): s.sql(f"set {k}={v}")
    try: s.sql(f"insert into {name} (id, ts, city, part) values ('{id}', 1, 'sp', 'p0')")
    finally:
        for k in conf: s.conf.unset(k)


def ordinary(python, build, label, kind, options={}, first_conf=None, opened={}):
    """Rows after one ordinary Spark insert with Spark's own default settings."""
    name = f"o_{build}_{label}_{kind}"; path = f"{OUT}/{name}"
    try:
        r = subprocess.run([python, "-c", CREATE, json.dumps(dict(path=path, name=name, type=kind, options=options, rows=FIRST, open=opened))], capture_output=True, text=True)
        assert r.returncode == 0, r.stderr[-500:]
        had = root(path) is not None, os.path.exists(path + "/.hoodie/metadata")
        s.sql(f"create table {name} using hudi location '{path}'"); want = list(FLAT)
        if first_conf: insert(name, "first", first_conf); want.append(("first", 1, "sp"))
        insert(name, "spark"); want.append(("spark", 1, "sp"))
        got = {"Spark default read": sorted((r.id, r.ts, r.city) for r in s.read.format("hudi").load(path).select("id", "ts", "city").collect()), "Spark with metadata table": spark_rows(path, "true"), "Spark without": spark_rows(path, "false")}
        say(f"{name}: before: root file {had[0]}, metadata table {had[1]}; {'ALL ROWS' if all(g == sorted(want) for g in got.values()) else 'ROWS HIDDEN'};", ", ".join(f"{k} {len(g)} of {len(want)}" for k, g in got.items()))
    except Exception as e: say(f"{name}: ERROR {type(e).__name__}: {str(e)[:500]}"); traceback.print_exc()


say("hudi-rs under test", version("hudi"), "| Spark", s.version)
say("===== one ordinary Spark insert, Spark default settings")
for build, python in (("0.7.0", OLD), ("main", MAIN), ("fix", sys.executable)):
    build = build.replace(".", "")
    for kind in ("cow", "mor"):
        ordinary(python, build, "defaults", kind)
        ordinary(python, build, "opened_with_metadata_off", kind, opened={"hoodie.metadata.enable": "false"})
        ordinary(python, build, "created_with_metadata_off", kind, dict(metadata_table_enabled=False))
        ordinary(python, build, "defaults_then_spark_metadata_off", kind, first_conf={"hoodie.metadata.enable": "false"})

say("===== a 0.7.0 table that already lost rows: one hudi-rs append, delete the metadata table, one Spark insert")
for kind in ("cow", "mor"):
    name = f"repair_{kind}"; path = f"{OUT}/{name}"
    try:
        r = subprocess.run([OLD, "-c", CREATE, json.dumps(dict(path=path, name=name, type=kind, options=dict(metadata_table_enabled=False), rows=FIRST, open={}))], capture_output=True, text=True); assert r.returncode == 0, r.stderr[-500:]
        s.sql(f"create table {name} using hudi location '{path}'"); insert(name, "spark"); lost = len(spark_rows(path, "true"))
        HudiTable(path).append(table([("rs", 1, "rs", "p0")]))
        s.sql(f"call delete_metadata_table(table => '{name}')").collect(); insert(name, "after")
        say(f"{name}: after the Spark insert {lost} of 41 rows; root file {root(path) is not None}; at the end Spark {len(spark_rows(path, 'true'))}, without the metadata table {len(spark_rows(path, 'false'))}, hudi-rs {len(rust_rows(path))} of 43")
    except Exception as e: say(name, "ERROR", str(e)[:400]); traceback.print_exc()

say("===== Java 1.2.1 reads the root file")
jvm = s.sparkContext._jvm
def java_reads(path):
    P = jvm.org.apache.hudi.storage.StoragePath(path)
    conf = jvm.org.apache.hudi.hadoop.fs.HadoopFSUtils.getStorageConf(s.sparkContext._jsc.hadoopConfiguration())
    st = jvm.org.apache.hudi.storage.HoodieStorageUtils.getStorage(P, conf)
    m = jvm.org.apache.hudi.common.model.HoodiePartitionMetadata(st, P); m.readFromFS()
    return m.getPartitionDepth(), m.readPartitionCreatedCommitTime().get(), jvm.org.apache.hudi.common.model.HoodiePartitionMetadata.hasPartitionMetadata(st, P), jvm.org.apache.hudi.common.util.TablePathUtils.getTablePath(st, P).get().toString() == path
s.sql(f"create table by_spark (id string, ts bigint, city string, part string) using hudi tblproperties (primaryKey='id', preCombineField='ts') location '{OUT}/by_spark'")
s.sql("insert into by_spark values ('a', 1, 'x', 'p')")
create(sys.executable, f"{OUT}/by_rs", "by_rs", "cow", True)
content = {}
for n in ("by_spark", "by_rs"):
    try: say(n, repr(root(f"{OUT}/{n}")), "| Java reads (depth, commit time, present, finds the table):", java_reads(f"{OUT}/{n}"))
    except Exception as e: say(n, "ERROR", str(e)[:400])
    content[n] = sorted(l.split("=")[0] if l.startswith("commitTime") else l for l in root(f"{OUT}/{n}").splitlines() if not (l.startswith("#") and l != "#partition metadata"))
say("same content but the date line and the instant:", content["by_spark"] == content["by_rs"], "| line order the same:", [l.split("=")[0] for l in root(f"{OUT}/by_spark").splitlines() if "=" in l] == [l.split("=")[0] for l in root(f"{OUT}/by_rs").splitlines() if "=" in l])

say("===== a partitioned Spark table whose properties lost the partition fields")
for with_file in (False, True):
    name = f"stripped_{'with' if with_file else 'without'}_root_file"; path = f"{OUT}/{name}"
    try:
        s.sql(f"create table {name}_src (id string, ts bigint, city string, part string) using hudi tblproperties (primaryKey='id', preCombineField='ts') partitioned by (part) location '{path}'")
        s.sql(f"insert into {name}_src (id, ts, city, part) values " + ", ".join(str(r) for r in FIRST))
        p = path + "/.hoodie/hoodie.properties"; lines = [l for l in open(p) if not l.startswith(("hoodie.table.partition.fields=", "hoodie.table.checksum="))]; open(p, "w").writelines(lines)
        if os.path.exists(path + "/.hoodie/.hoodie.properties.crc"): os.remove(path + "/.hoodie/.hoodie.properties.crc")
        try: HudiTable(path).append(table([("rs", 1, "rs", "p0")])); wrote = "ok"
        except Exception as e: wrote = f"{type(e).__name__}: {str(e)[:160]}"
        say(f"{name}: hudi-rs append {wrote}; root file {root(path) is not None}")
        if with_file: open(f"{path}/{FILE}", "w").write("#partition metadata\ncommitTime=1\npartitionDepth=0\n")
        shutil.rmtree(path + "/.hoodie/metadata"); lines = [l for l in open(p) if not l.startswith("hoodie.table.metadata.partitions")]; open(p, "w").writelines(lines + ["hoodie.table.partition.fields=part\n"])
        if os.path.exists(path + "/.hoodie/.hoodie.properties.crc"): os.remove(path + "/.hoodie/.hoodie.properties.crc")
        s.sql(f"create table {name} using hudi location '{path}'"); insert(name, "spark")
        full, seen = spark_rows(path, "false"), spark_rows(path, "true")
        say(f"    after Spark rebuilt the metadata table: {len(seen)} rows with it, {len(full)} without it; partition rows seen {sum(r[0].startswith('k') for r in seen)} of 40")
    except Exception as e: say(name, "ERROR", str(e)[:500]); traceback.print_exc()
say("END")
